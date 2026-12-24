// Package discovery orchestrates authenticated upstream model refreshes.
package discovery

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/crypto"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/webhook"
)

type ErrorKind string

const (
	ErrorNotFound    ErrorKind = "not_found"
	ErrorUnavailable ErrorKind = "unavailable"
	ErrorUpstream    ErrorKind = "upstream"
	ErrorInternal    ErrorKind = "internal"
)

type Error struct {
	Kind     ErrorKind
	Category string
}

func (e *Error) Error() string { return fmt.Sprintf("discovery failed: %s", e.Category) }

// probePersistenceDisabledKey marks a probe used by a higher-level monitor
// that owns the health-history write. The normal Probe API keeps its durable
// side effects for callers such as the Admin refresh endpoint.
type probePersistenceDisabledKey struct{}

// WithoutProbePersistence runs Probe in read/probe mode. It is intended for
// healthsweep and the scheduled discovery cron, which grade the result and
// persist their own verdicts; avoiding the default Probe writes prevents
// duplicate channel/history rows.
func WithoutProbePersistence(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, probePersistenceDisabledKey{}, true)
}

func probePersistenceEnabled(ctx context.Context) bool {
	disabled, _ := ctx.Value(probePersistenceDisabledKey{}).(bool)
	return !disabled
}

type RefreshResult struct {
	ChannelID      int64     `json:"channel_id"`
	Adapter        string    `json:"adapter"`
	Models         []string  `json:"models"`
	LatencyMs      int       `json:"latency_ms"`
	CheckedAt      time.Time `json:"checked_at"`
	CreatedRoutes  int       `json:"created_routes"`
	CreatedMembers int       `json:"created_members"`
	DeletedMembers int       `json:"deleted_members"`
	DeletedRoutes  int       `json:"deleted_routes"`
	// SkippedEmpty means the upstream answered with an empty model list while
	// the channel had models before; the previous snapshot was kept.
	SkippedEmpty bool `json:"skipped_empty,omitempty"`
	// ShrinkGuard means the snapshot collapsed to less than half of the
	// previous catalogue and was treated as partial for one round; the old
	// snapshot was kept and removals were flagged until confirmed.
	ShrinkGuard bool `json:"shrink_guard,omitempty"`
}

// shrinkGuardMinModels is the smallest previous catalogue that gets the
// suspicious-shrink guard (small channels are not worth protecting from a
// 1->2 model list edit).
const shrinkGuardMinModels = 20

type ProbeResult struct {
	ChannelID int64    `json:"channel_id"`
	Adapter   string   `json:"adapter"`
	Models    []string `json:"models"`
	// CredentialModels maps each usable credential to the models it could list.
	CredentialModels map[int64][]string `json:"credential_models,omitempty"`
	// KeysAttempted/KeysListed expose per-round multi-key coverage: when only
	// some of the channel's keys answered, the merged list may be incomplete
	// and removals derived from it are flagged as possible false positives.
	KeysAttempted int       `json:"keys_attempted,omitempty"`
	KeysListed    int       `json:"keys_listed,omitempty"`
	LatencyMs     int       `json:"latency_ms"`
	CheckedAt     time.Time `json:"checked_at"`
}

type RefreshItem struct {
	ChannelID int64          `json:"channel_id"`
	Result    *RefreshResult `json:"result,omitempty"`
	Error     string         `json:"error,omitempty"`
	Skipped   bool           `json:"skipped,omitempty"`
}

type RefreshSummary struct {
	Items        []RefreshItem `json:"items"`
	SuccessCount int           `json:"success_count"`
	FailureCount int           `json:"failure_count"`
	SkippedCount int           `json:"skipped_count"`
}

type Service struct {
	db       *store.DB
	enc      *crypto.Encrypter
	registry *adapters.Registry
	now      func() time.Time

	// shrinkMu guards shrinkStreak, the per-channel count of consecutive
	// snapshots that collapsed to less than half of the previous catalogue.
	shrinkMu     sync.Mutex
	shrinkStreak map[int64]int
	// recoveryMu guards the passive-recovery probe configuration.
	recoveryMu       sync.RWMutex
	recoveryEnabled  bool
	recoveryInterval time.Duration
	// notifier delivers operational webhooks (auto-disable/recovery).
	notifier atomic.Pointer[webhook.Notifier]
}

// SetRecoveryConfig hot-applies the passive-recovery probe configuration.
func (s *Service) SetRecoveryConfig(enabled bool, interval time.Duration) {
	s.recoveryMu.Lock()
	defer s.recoveryMu.Unlock()
	s.recoveryEnabled = enabled
	s.recoveryInterval = interval
}

// recoveryConfig returns the current passive-recovery probe configuration.
func (s *Service) recoveryConfig() (bool, time.Duration) {
	s.recoveryMu.RLock()
	defer s.recoveryMu.RUnlock()
	return s.recoveryEnabled, s.recoveryInterval
}

func (s *Service) nextShrinkStreak(channelID int64) int {
	s.shrinkMu.Lock()
	defer s.shrinkMu.Unlock()
	if s.shrinkStreak == nil {
		s.shrinkStreak = make(map[int64]int)
	}
	streak, ok := s.shrinkStreak[channelID]
	if !ok && s.db != nil && s.db.DiscoveredModel != nil {
		// Continue the persisted streak after a process restart so a real
		// collapse is still accepted on the second round instead of being
		// held again from zero after every deploy.
		if persisted, err := s.db.DiscoveredModel.ShrinkStreak(channelID); err == nil {
			streak = persisted
		}
	}
	streak++
	s.shrinkStreak[channelID] = streak
	if s.db != nil && s.db.DiscoveredModel != nil {
		if err := s.db.DiscoveredModel.SetShrinkStreak(channelID, streak); err != nil {
			log.Printf("discovery: persist shrink streak channel=%d: %v", channelID, err)
		}
	}
	return streak
}

func (s *Service) resetShrinkStreak(channelID int64) {
	s.shrinkMu.Lock()
	defer s.shrinkMu.Unlock()
	delete(s.shrinkStreak, channelID)
	if s.db != nil && s.db.DiscoveredModel != nil {
		if err := s.db.DiscoveredModel.SetShrinkStreak(channelID, 0); err != nil {
			log.Printf("discovery: clear shrink streak channel=%d: %v", channelID, err)
		}
	}
}

func New(db *store.DB, enc *crypto.Encrypter, registry *adapters.Registry) *Service {
	return &Service{db: db, enc: enc, registry: registry, now: time.Now}
}

// SetWebhookNotifier installs the operational webhook notifier (nil disables).
func (s *Service) SetWebhookNotifier(notifier *webhook.Notifier) {
	s.notifier.Store(notifier)
}

func (s *Service) Probe(ctx context.Context, channelID int64) (*ProbeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	persist := probePersistenceEnabled(ctx)
	channel, err := s.db.Channel.GetByID(channelID)
	if err != nil {
		return nil, internalError("channel_lookup")
	}
	if channel == nil {
		return nil, &Error{Kind: ErrorNotFound, Category: "channel_not_found"}
	}
	if channel.Status != domain.StatusEnabled && channel.Status != domain.StatusAutoDisabled {
		return nil, unavailableError("channel_disabled")
	}
	if channel.SiteID == nil {
		return nil, unavailableError("site_unavailable")
	}
	site, err := s.db.Site.GetByID(*channel.SiteID)
	if err != nil {
		return nil, internalError("site_lookup")
	}
	if site == nil || site.Status != domain.StatusEnabled {
		return nil, unavailableError("site_unavailable")
	}
	adapter, ok := s.registry.Resolve(channel.TypeHint, site.Platform)
	if !ok {
		return nil, unavailableError("unsupported_adapter")
	}
	credentials, err := s.resolveAPIKeyPool(channel, site.ID)
	if err != nil {
		return nil, err
	}
	if len(credentials) == 0 {
		if persist {
			checkedAt := s.now()
			_ = s.db.Channel.RecordProbeFailure(channel.ID, checkedAt, domain.CategoryCredentialUnavailable)
			_ = s.db.HealthHistory.Append(channel.ID, domain.ProbeKindProbe, false, 0, domain.CategoryCredentialUnavailable, checkedAt)
		}
		return nil, unavailableError(domain.CategoryCredentialUnavailable)
	}
	baseURL := channel.BaseURL
	if baseURL == "" {
		baseURL = site.BaseURL
	}
	// Carry the channel's header_override into model listing so discovery
	// probes the upstream under the same custom headers as relay traffic.
	ctx = adapters.WithHeaderOverride(ctx, channel.HeaderOverride)
	started := s.now()
	models, perKey, lastErr, lastCredential, fatal := s.probeModels(ctx, adapter, baseURL, credentials)
	if fatal != nil {
		if errors.Is(fatal, context.Canceled) || errors.Is(fatal, context.DeadlineExceeded) {
			return nil, fatal
		}
		if persist {
			checkedAt := s.now()
			_ = s.db.Channel.RecordProbeFailure(channel.ID, checkedAt, domain.CategoryInvalidBaseURL)
			_ = s.db.HealthHistory.Append(channel.ID, domain.ProbeKindProbe, false, 0, domain.CategoryInvalidBaseURL, checkedAt)
		}
		return nil, unavailableError(domain.CategoryInvalidBaseURL)
	}
	if lastErr != nil && isTransientListError(lastErr) {
		// Cloudflare-protected public sites often drop a single request
		// (challenge, TLS, timeout). Retry once before recording a failure so
		// a flaky upstream does not flip the badge to "unreachable" for one
		// bad sample. Auth rejections are not retried.
		select {
		case <-ctx.Done():
			return nil, lastErr
		case <-time.After(1200 * time.Millisecond):
		}
		models, perKey, lastErr, lastCredential, fatal = s.probeModels(ctx, adapter, baseURL, credentials)
		if fatal != nil {
			if errors.Is(fatal, context.Canceled) || errors.Is(fatal, context.DeadlineExceeded) {
				return nil, fatal
			}
			if persist {
				checkedAt := s.now()
				_ = s.db.Channel.RecordProbeFailure(channel.ID, checkedAt, domain.CategoryInvalidBaseURL)
				_ = s.db.HealthHistory.Append(channel.ID, domain.ProbeKindProbe, false, 0, domain.CategoryInvalidBaseURL, checkedAt)
			}
			return nil, unavailableError(domain.CategoryInvalidBaseURL)
		}
	}
	if lastErr != nil {
		if errors.Is(lastErr, context.Canceled) || errors.Is(lastErr, context.DeadlineExceeded) {
			return nil, lastErr
		}
		credentialKind := ""
		if lastCredential != nil {
			credentialKind = lastCredential.Kind
		}
		category := categoryForListError(lastErr, credentialKind)
		if persist {
			checkedAt := s.now()
			_ = s.db.Channel.RecordProbeFailure(channel.ID, checkedAt, category)
			_ = s.db.HealthHistory.Append(channel.ID, domain.ProbeKindProbe, false, 0, category, checkedAt)
		}
		return nil, &Error{Kind: ErrorUpstream, Category: category}
	}
	checkedAt := s.now()
	latency := int(checkedAt.Sub(started).Milliseconds())
	// A healthy probe restores an auto-disabled channel and reports recovery.
	if persist {
		recovered, _ := s.db.Channel.RecoverAutoDisabled(channel.ID)
		if recovered {
			if notifier := s.notifier.Load(); notifier != nil {
				notifier.Notify(context.Background(), webhook.ChannelRecovered, channel.ID, channel.Name, "probe ok")
			}
		}
		_ = s.db.Channel.RecordProbeSuccess(channel.ID, checkedAt)
		_ = s.db.HealthHistory.Append(channel.ID, domain.ProbeKindProbe, true, latency, "", checkedAt)
	}
	return &ProbeResult{
		ChannelID:        channel.ID,
		Adapter:          adapter.Name(),
		Models:           models,
		CredentialModels: perKey,
		KeysAttempted:    len(credentials),
		KeysListed:       len(perKey),
		LatencyMs:        latency,
		CheckedAt:        checkedAt,
	}, nil
}

// probeModels lists models with EVERY usable key in the pool and merges the
// results. Upstream groups differ per key: a New API token bound to one group
// sees only that group's models, so stopping at the first success misses the
// others. The per-key lists are returned so the snapshot can record which key
// serves which model (used by routing to pick a capable key). Keys that fail
// (empty decrypt, auth error, transport error) are skipped; fatal errors
// (invalid base URL, context cancellation) abort immediately.
func (s *Service) probeModels(ctx context.Context, adapter adapters.ModelAdapter, baseURL string, credentials []domain.Credential) (models []string, perKey map[int64][]string, lastErr error, lastCredential *domain.Credential, fatal error) {
	merged := make(map[string]struct{})
	perKey = make(map[int64][]string)
	for index := range credentials {
		credential := credentials[index]
		lastCredential = &credential
		plaintext, decryptErr := s.enc.Decrypt(string(credential.SecretEnc))
		if decryptErr != nil || len(plaintext) == 0 {
			lastErr = unavailableError(domain.CategoryCredentialUnavailable)
			continue
		}
		listed, listErr := adapter.ListModels(ctx, baseURL, string(plaintext))
		for i := range plaintext {
			plaintext[i] = 0
		}
		if listErr != nil {
			lastErr = listErr
			if errors.Is(listErr, context.Canceled) || errors.Is(listErr, context.DeadlineExceeded) {
				return nil, nil, nil, nil, listErr
			}
			var adapterErr *adapters.Error
			if errors.As(listErr, &adapterErr) && adapterErr.Kind == adapters.ErrorInvalidURL {
				return nil, nil, nil, nil, listErr
			}
			continue
		}
		seen := make(map[string]struct{}, len(listed))
		for _, model := range listed {
			seen[model] = struct{}{}
			merged[model] = struct{}{}
		}
		perKey[credential.ID] = make([]string, 0, len(seen))
		for model := range seen {
			perKey[credential.ID] = append(perKey[credential.ID], model)
		}
		sort.Strings(perKey[credential.ID])
	}
	if len(merged) == 0 {
		// An upstream that lists nothing is a healthy channel with an empty
		// catalogue, and this slice goes straight into the refresh payload where
		// the console reads `.models.length`. A nil slice marshals to
		// `"models": null` and blanked the whole page there, so the empty case
		// must still be an array.
		return []string{}, perKey, lastErr, lastCredential, nil
	}
	models = make([]string, 0, len(merged))
	for model := range merged {
		models = append(models, model)
	}
	sort.Strings(models)
	return models, perKey, nil, lastCredential, nil
}

// isTransientListError reports whether a model-list failure is worth one
// retry: transport-level failures only (timeout, TLS, connection reset, CF
// challenge). Auth and payload rejections are excluded.
func isTransientListError(err error) bool {
	var adapterErr *adapters.Error
	if errors.As(err, &adapterErr) {
		return adapterErr.Kind == adapters.ErrorTransport
	}
	return false
}

// resolveAPIKeyPool returns enabled api_key credentials for discovery, bound key first.
func (s *Service) resolveAPIKeyPool(channel *domain.Channel, siteID int64) ([]domain.Credential, error) {
	seen := make(map[int64]struct{})
	var pool []domain.Credential
	appendIfUsable := func(credential *domain.Credential) {
		if credential == nil {
			return
		}
		if _, exists := seen[credential.ID]; exists {
			return
		}
		if credential.SiteID != siteID || credential.Status != domain.StatusEnabled || len(credential.SecretEnc) == 0 {
			return
		}
		if !strings.EqualFold(credential.Kind, "api_key") {
			return
		}
		seen[credential.ID] = struct{}{}
		pool = append(pool, *credential)
	}
	if channel.CredentialID != nil {
		bound, err := s.db.Credential.GetByID(*channel.CredentialID)
		if err != nil {
			return nil, internalError("credential_lookup")
		}
		appendIfUsable(bound)
	}
	siteKeys, err := s.db.Credential.ListEnabledAPIKeysBySite(siteID)
	if err != nil {
		return nil, internalError("credential_lookup")
	}
	for index := range siteKeys {
		appendIfUsable(&siteKeys[index])
	}
	return pool, nil
}

func (s *Service) Refresh(ctx context.Context, channelID int64) (*RefreshResult, error) {
	probe, err := s.Probe(ctx, channelID)
	if err != nil {
		return nil, err
	}
	partial := probe.KeysAttempted > 1 && probe.KeysListed < probe.KeysAttempted
	old, listErr := s.db.DiscoveredModel.List(&probe.ChannelID)
	if listErr != nil {
		return nil, internalError("persistence_failure")
	}
	// An upstream that suddenly returns an empty model catalogue (transient
	// gateway response, key-group reset, middleware answering {"data":[]})
	// must not wipe the last good snapshot or mark every model removed. Keep
	// the previous models and tell the caller the snapshot was ignored.
	if len(probe.Models) == 0 && !partial && len(old) > 0 {
		kept := make([]string, 0, len(old))
		for _, row := range old {
			kept = append(kept, row.ModelName)
		}
		sort.Strings(kept)
		log.Printf("discovery: channel %d returned an empty model list; keeping the previous %d models", probe.ChannelID, len(kept))
		return &RefreshResult{
			ChannelID: probe.ChannelID, Adapter: probe.Adapter, Models: kept,
			LatencyMs: probe.LatencyMs, CheckedAt: probe.CheckedAt, SkippedEmpty: true,
		}, nil
	}
	// A snapshot that suddenly collapses to less than half of the previous
	// catalogue is treated like a partial discovery for one round: upstream
	// relays occasionally answer with a truncated list (production channel 50
	// alternated between 1000+ additions and removals a day) and the missing
	// models must not be marked removed until a second snapshot confirms the
	// smaller list. A genuine mass removal still commits on the next round.
	shrinkGuard := false
	if !partial && len(old) >= shrinkGuardMinModels && len(probe.Models) > 0 && len(probe.Models)*2 < len(old) {
		if s.nextShrinkStreak(probe.ChannelID) < 2 {
			partial = true
			shrinkGuard = true
			log.Printf("discovery: channel %d model list shrank from %d to %d; holding the previous snapshot for one confirm round", probe.ChannelID, len(old), len(probe.Models))
		} else {
			s.resetShrinkStreak(probe.ChannelID)
		}
	} else {
		s.resetShrinkStreak(probe.ChannelID)
	}
	reconciled, err := s.db.DiscoveredModel.Reconcile(ctx, store.ReconcileInput{
		ChannelID:        probe.ChannelID,
		Models:           probe.Models,
		CredentialModels: probe.CredentialModels,
		PartialDiscovery: partial,
		Source:           probe.Adapter,
		LatencyMs:        probe.LatencyMs,
		CheckedAt:        probe.CheckedAt,
	})
	if err != nil {
		return nil, internalError("persistence_failure")
	}
	// Best-effort capability auto-tagging: give newly discovered models a
	// protocol classification so the workbench and shim can reason about them
	// without an operator visit. Rows that already exist (including manual
	// overrides) are left alone, and a failure here must never fail a refresh.
	for _, model := range probe.Models {
		if tagErr := s.db.ModelCapability.AutoTag(model); tagErr != nil {
			break
		}
	}
	return &RefreshResult{
		ChannelID: probe.ChannelID, Adapter: probe.Adapter, Models: probe.Models,
		LatencyMs: probe.LatencyMs, CheckedAt: probe.CheckedAt,
		CreatedRoutes: reconciled.CreatedRoutes, CreatedMembers: reconciled.CreatedMembers,
		DeletedMembers: reconciled.DeletedMembers, ShrinkGuard: shrinkGuard,
	}, nil
}

func (s *Service) RefreshAll(ctx context.Context) (*RefreshSummary, error) {
	started := time.Now()
	summary, err := s.refreshAll(ctx)
	var payload any
	if summary != nil {
		payload = map[string]any{
			"success": summary.SuccessCount,
			"failure": summary.FailureCount,
			"skipped": summary.SkippedCount,
			"total":   len(summary.Items),
		}
		failures := make([]refreshFailureDetail, 0)
		for _, item := range summary.Items {
			if item.Error == "" {
				continue
			}
			log.Printf("discovery: channel %d refresh failed: %s", item.ChannelID, item.Error)
			if len(failures) < maxRefreshFailureDetails {
				failures = append(failures, refreshFailureDetail{ChannelID: item.ChannelID, Error: item.Error})
			}
		}
		if len(failures) > 0 {
			payload.(map[string]any)["failures"] = failures
		}
	}
	_ = s.db.RecordJobRun("discovery_refresh", started, time.Since(started), err, payload)
	return summary, err
}

// refreshFailureDetail is a compact per-channel failure entry recorded in the
// discovery_refresh job_runs summary so operators can see which channel failed
// without re-running the whole sweep.
type refreshFailureDetail struct {
	ChannelID int64  `json:"channel_id"`
	Error     string `json:"error"`
}

const maxRefreshFailureDetails = 10

func (s *Service) refreshAll(ctx context.Context) (*RefreshSummary, error) {
	channels, err := s.db.Channel.ListProbeable()
	if err != nil {
		return nil, internalError("channel_list")
	}
	sort.Slice(channels, func(i, j int) bool { return channels[i].ID < channels[j].ID })
	summary := &RefreshSummary{Items: make([]RefreshItem, 0, len(channels))}
	for _, channel := range channels {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// probe_disabled opts a channel out of every automatic probe. This bulk
		// refresh runs on a schedule (and is triggered by external syncs), so it
		// must honour the flag just like the passive recovery loop does.
		// Explicit single-channel Refresh from the console still works.
		if channel.ProbeDisabled {
			summary.SkippedCount++
			summary.Items = append(summary.Items, RefreshItem{ChannelID: channel.ID, Skipped: true})
			continue
		}
		// Auto-disabled channels are probed for passive recovery without
		// touching their model reconciliation state. In silent mode (scheduled
		// discovery) recovery belongs to the health sweep / recovery loop, so
		// skip them instead of probing without persistence.
		if channel.Status == domain.StatusAutoDisabled {
			if !probePersistenceEnabled(ctx) {
				summary.SkippedCount++
				summary.Items = append(summary.Items, RefreshItem{ChannelID: channel.ID, Skipped: true})
				continue
			}
			item := RefreshItem{ChannelID: channel.ID}
			if _, probeErr := s.Probe(ctx, channel.ID); probeErr != nil {
				item.Error = "recovery_probe_failed"
				summary.FailureCount++
			} else {
				// Probe restores the channel via RecoverAutoDisabled on success.
				summary.SuccessCount++
			}
			summary.Items = append(summary.Items, item)
			continue
		}
		result, refreshErr := s.Refresh(ctx, channel.ID)
		item := RefreshItem{ChannelID: channel.ID, Result: result}
		if refreshErr != nil {
			var discoveryErr *Error
			if errors.As(refreshErr, &discoveryErr) {
				item.Error = discoveryErr.Category
			} else {
				item.Error = "refresh_failed"
			}
			summary.FailureCount++
		} else if result != nil && result.SkippedEmpty {
			item.Error = "empty_snapshot_ignored"
			summary.FailureCount++
		} else {
			summary.SuccessCount++
		}
		summary.Items = append(summary.Items, item)
	}
	return summary, nil
}

// RunRecoveryLoop periodically probes auto-disabled channels and restores them
// when the upstream answers again. The enabled flag and interval come from the
// recovery configuration (hot-reloadable via SetRecoveryConfig).
func (s *Service) RunRecoveryLoop(ctx context.Context) {
	lastRun := time.Time{}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			enabled, interval := s.recoveryConfig()
			if !enabled || interval <= 0 {
				lastRun = time.Time{} // re-arm when re-enabled
				continue
			}
			if time.Since(lastRun) < interval {
				continue
			}
			lastRun = time.Now()
			probeCtx, cancel := context.WithTimeout(ctx, time.Minute)
			recovered := s.probeAutoDisabledOnce(probeCtx)
			cancel()
			if recovered > 0 {
				log.Printf("discovery: recovery probe restored %d auto-disabled channel(s)", recovered)
			}
		}
	}
}

// probeAutoDisabledOnce probes every auto-disabled channel once and returns how
// many recovered (Probe restores them internally on success).
func (s *Service) probeAutoDisabledOnce(ctx context.Context) int {
	channels, err := s.db.Channel.ListAutoDisabled()
	if err != nil {
		log.Printf("discovery: recovery list: %v", err)
		return 0
	}
	recovered := 0
	for _, channel := range channels {
		if ctx.Err() != nil {
			break
		}
		if channel.ProbeDisabled {
			// The operator opted this channel out of automatic probing. Recovery
			// would otherwise re-probe it every interval — exactly the unattended
			// traffic the flag exists to stop. Such a channel is restored by hand.
			continue
		}
		if _, probeErr := s.Probe(ctx, channel.ID); probeErr == nil {
			recovered++
		}
	}
	return recovered
}

func unavailableError(category string) error {
	return &Error{Kind: ErrorUnavailable, Category: category}
}

func internalError(category string) error {
	return &Error{Kind: ErrorInternal, Category: category}
}
