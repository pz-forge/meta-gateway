// Package healthsweep periodically probes every enabled channel and grades it
// operational / degraded / error, alerting on state transitions. Each channel
// runs on its own jittered timer (anti-thundering-herd); a semaphore bounds
// simultaneous probes; in-flight re-entry per channel is impossible by
// construction (one goroutine per channel). Probing reuses the SSRF-safe
// outbound client through discovery.Service.Probe.
package healthsweep

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/lan/meta-gateway/internal/discovery"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/webhook"
)

// State values reported by Status().
const (
	StateOperational = "operational"
	StateDegraded    = "degraded"
	StateError       = "error"
	StateUnknown     = "unknown"
)

// Config tunes the sweep loop.
type Config struct {
	Enabled             bool
	IntervalSeconds     int
	JitterSeconds       int
	DegradedThresholdMs int
	Concurrency         int
	TimeoutSeconds      int
	// MaxIntervalSeconds caps the adaptive probe interval for channels that
	// have been healthy for several consecutive probes (0 disables the
	// backoff; failures always reset the interval to IntervalSeconds).
	MaxIntervalSeconds int
}

// DefaultConfig returns sane defaults (disabled sweep).
func DefaultConfig() Config {
	return Config{
		Enabled:             false,
		IntervalSeconds:     300,
		JitterSeconds:       30,
		DegradedThresholdMs: 2000,
		Concurrency:         4,
		TimeoutSeconds:      15,
		MaxIntervalSeconds:  900,
	}
}

// ChannelHealth is one channel's latest sweep verdict.
type ChannelHealth struct {
	ChannelID int64     `json:"channel_id"`
	State     string    `json:"state"`
	LatencyMs int       `json:"latency_ms,omitempty"`
	Error     string    `json:"error,omitempty"`
	CheckedAt time.Time `json:"checked_at,omitempty"`
}

// prober is the probe surface used by the sweep; discovery.Service implements
// it. Abstracted so tests can inject a fake.
type prober interface {
	Probe(ctx context.Context, channelID int64) (*discovery.ProbeResult, error)
}

// Service owns the sweep lifecycle and per-channel state.
// cfg is guarded by cfgMu so SetConfig can hot-swap the sweep policy while
// the loops run; loops read the current config at the start of every round.
type Service struct {
	db       *store.DB
	probe    prober
	notifier *webhook.Notifier

	cfgMu sync.RWMutex
	cfg   Config

	// probeMu gates the actual upstream probes. Channel loops remain separate
	// so each channel keeps its own jitter, while this gate makes the exposed
	// Concurrency setting a real global ceiling and supports hot changes.
	probeMu     sync.Mutex
	probeActive int
	probeWake   chan struct{}

	lifecycleMu sync.Mutex
	ctx         context.Context
	cancel      context.CancelFunc
	stopping    bool
	wg          sync.WaitGroup

	mu           sync.RWMutex
	status       map[int64]ChannelHealth
	pendingState map[int64]string

	// jobMu guards the aggregated job_runs batch for the whole sweep. Instead of
	// recording one job_runs row per channel probe (which floods the table with
	// thousands of rows per day), probes are folded into a single round summary
	// and flushed on a timer.
	jobMu    sync.Mutex
	jobBatch *sweepJobBatch
}

// sweepJobFlushInterval is how often the aggregated health_sweep round is
// recorded. It is independent from the per-channel probe interval.
const sweepJobFlushInterval = 5 * time.Minute

// sweepProbeFailure describes one non-operational probe inside a round.
type sweepProbeFailure struct {
	ChannelID int64  `json:"channel_id"`
	State     string `json:"state"`
	Error     string `json:"error,omitempty"`
}

// sweepJobBatch accumulates probe outcomes for the current health_sweep round.
type sweepJobBatch struct {
	startedAt time.Time
	probed    int
	states    map[string]int
	failures  []sweepProbeFailure
}

const maxSweepFailures = 20

// SetConfig hot-applies a new sweep policy while the service runs. Loops pick
// it up at the next round; disabling stops spawning (existing loops drain on
// their next round boundary). Enabling while running spawns immediately so a
// toggle from Admin takes effect without waiting for the supervisor tick.
func (s *Service) SetConfig(cfg Config) {
	s.cfgMu.Lock()
	s.cfg = sanitizeConfig(cfg)
	enabled := s.cfg.Enabled
	s.cfgMu.Unlock()
	s.wakeProbeWaiters()
	if enabled {
		if ctx, ok := s.runningContext(); ok {
			s.spawnForEnabled(ctx)
		}
	}
}

// loadCfg returns a copy of the current sweep policy.
func (s *Service) loadCfg() Config {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.cfg
}

// sanitizeConfig clamps a sweep policy into its safe domain (same rules as New).
func sanitizeConfig(cfg Config) Config {
	if cfg.IntervalSeconds <= 0 {
		cfg.IntervalSeconds = 300
	}
	if cfg.JitterSeconds < 0 {
		cfg.JitterSeconds = 0
	}
	if cfg.JitterSeconds > cfg.IntervalSeconds {
		cfg.JitterSeconds = cfg.IntervalSeconds
	}
	if cfg.DegradedThresholdMs <= 0 {
		cfg.DegradedThresholdMs = 2000
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 15
	}
	if cfg.MaxIntervalSeconds < 0 {
		cfg.MaxIntervalSeconds = 0
	}
	if cfg.MaxIntervalSeconds > 0 && cfg.MaxIntervalSeconds < cfg.IntervalSeconds {
		cfg.MaxIntervalSeconds = cfg.IntervalSeconds
	}
	return cfg
}

// probeForbiddenIntervalSeconds is the wait before re-probing a channel whose
// /v1/models endpoint answered with an HTTP block/challenge page (403 Forbidden,
// Cloudflare challenge, captcha, …). Such an upstream is actively refusing the
// probe, not failing it: poking it on the normal backoff just keeps rattling a
// door that is telling us to go away — noise for us and risk for the upstream
// key. One hour keeps a recovered upstream discoverable without hammering it.
const probeForbiddenIntervalSeconds = 3600

// effectiveInterval returns the probe interval for a channel given its probe
// streak. A positive streak counts consecutive operational probes, a negative
// one counts consecutive failures: both back off identically (base -> 2x base
// -> cap) so a dead channel is not probed more often than a healthy one.
// Keeping the failure side symmetric also stops a broken upstream from being
// hit at the fastest cadence indefinitely.
func effectiveInterval(cfg Config, streak int) int {
	if streak < 0 {
		streak = -streak
	}
	base := cfg.IntervalSeconds
	if cfg.MaxIntervalSeconds <= base || streak < 3 {
		return base
	}
	if streak >= 6 {
		return cfg.MaxIntervalSeconds
	}
	d := base * 2
	if d > cfg.MaxIntervalSeconds {
		d = cfg.MaxIntervalSeconds
	}
	return d
}

// New builds the sweep service. notifier may be nil (alerts disabled).
func New(db *store.DB, probe prober, notifier *webhook.Notifier, cfg Config) *Service {
	return &Service{
		db:           db,
		probe:        probe,
		notifier:     notifier,
		cfg:          sanitizeConfig(cfg),
		status:       make(map[int64]ChannelHealth),
		pendingState: make(map[int64]string),
		probeWake:    make(chan struct{}),
	}
}

// Start launches one jittered probe loop per enabled channel. Idempotent.
func (s *Service) Start() {
	s.lifecycleMu.Lock()
	if s.cancel != nil || s.stopping {
		s.lifecycleMu.Unlock()
		return // already running
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	ctx := s.ctx
	s.wg.Add(2)
	s.lifecycleMu.Unlock()
	go s.supervisor(ctx)
	go s.jobFlusher(ctx)
}

// Stop cancels the loops and waits for in-flight probes to finish.
func (s *Service) Stop() {
	s.lifecycleMu.Lock()
	if s.cancel == nil {
		s.lifecycleMu.Unlock()
		return
	}
	s.stopping = true
	cancel := s.cancel
	s.lifecycleMu.Unlock()
	cancel()
	s.wg.Wait()
	s.lifecycleMu.Lock()
	s.cancel = nil
	s.ctx = nil
	s.stopping = false
	s.lifecycleMu.Unlock()
}

func (s *Service) runningContext() (context.Context, bool) {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.cancel == nil || s.stopping || s.ctx == nil {
		return nil, false
	}
	return s.ctx, true
}

// Status returns the latest verdict for every known channel.
func (s *Service) Status() []ChannelHealth {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]ChannelHealth, 0, len(s.status))
	for _, h := range s.status {
		out = append(out, h)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ChannelID < out[j].ChannelID })
	return out
}

// supervisor periodically reloads the enabled channel set so admin edits are
// picked up without a restart, and (re)spawns per-channel loops. The tick is
// fixed at 15s (independent of the sweep interval) so both channel-set changes
// and a runtime enable/disable toggle take effect quickly.
func (s *Service) supervisor(ctx context.Context) {
	defer s.wg.Done()
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	s.spawnForEnabled(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.spawnForEnabled(ctx)
		}
	}
}

// spawnForEnabled starts loops for enabled channels that have none. Loops
// self-terminate when the channel disappears from the enabled set or the sweep
// is switched off; the supervisor re-creates them on the next reload.
func (s *Service) spawnForEnabled(ctx context.Context) {
	// Coordinate WaitGroup additions with Stop. Once stopping begins no new
	// channel loop may be added while Stop is waiting for the existing set.
	s.lifecycleMu.Lock()
	if s.cancel == nil || s.stopping {
		s.lifecycleMu.Unlock()
		return
	}
	s.lifecycleMu.Unlock()
	if !s.loadCfg().Enabled {
		// Sweep disabled: do not spawn; live loops drain on their next round.
		return
	}
	if s.db == nil || s.db.Channel == nil {
		return
	}
	channels, err := s.db.Channel.ListEnabled()
	if err != nil {
		log.Printf("healthsweep: list channels: %v", err)
		return
	}
	active := make(map[int64]bool, len(channels))
	for _, ch := range channels {
		if ch.ProbeDisabled {
			// Operator opted this channel out of automatic probing: some
			// upstreams treat any periodic traffic as abuse and ban the key.
			// It stays in service for real traffic, just unprobed. Leaving it
			// out of `active` also retires a loop that was running before the
			// flag was flipped.
			continue
		}
		active[ch.ID] = true
		if !s.reserveLoop(ch.ID) {
			continue
		}
		s.lifecycleMu.Lock()
		if s.cancel == nil || s.stopping {
			s.lifecycleMu.Unlock()
			s.mu.Lock()
			delete(s.status, ch.ID)
			delete(s.pendingState, ch.ID)
			s.mu.Unlock()
			break
		}
		s.wg.Add(1)
		s.lifecycleMu.Unlock()
		go s.channelLoop(ctx, ch.ID)
	}
	s.mu.Lock()
	for id := range s.status {
		if !active[id] {
			delete(s.status, id)
			delete(s.pendingState, id)
		}
	}
	s.mu.Unlock()
}

// reserveLoop atomically marks a channel as live before the goroutine is
// launched. SetConfig and the supervisor can call spawnForEnabled concurrently;
// reserving under the status lock prevents both callers from starting a loop.
func (s *Service) reserveLoop(channelID int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.status[channelID]; exists {
		return false
	}
	s.status[channelID] = ChannelHealth{ChannelID: channelID, State: StateUnknown}
	delete(s.pendingState, channelID)
	return true
}

// channelLoop probes one channel forever, with jitter between rounds. It
// re-reads the sweep config at every round so interval/jitter changes are
// picked up live, and exits when the sweep is disabled at runtime or when the
// channel it belongs to is deleted/disabled (the supervisor re-creates the
// loop if the channel is enabled again).
func (s *Service) channelLoop(ctx context.Context, channelID int64) {
	defer s.wg.Done()
	// Register liveness (entry with unknown state) so the supervisor does not
	// spawn a duplicate loop.
	s.mu.Lock()
	s.status[channelID] = ChannelHealth{ChannelID: channelID, State: StateUnknown}
	delete(s.pendingState, channelID)
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.status, channelID)
		delete(s.pendingState, channelID)
		s.mu.Unlock()
	}()
	probeStreak := 0
	for {
		cfg := s.loadCfg()
		if !cfg.Enabled {
			return // sweep switched off at runtime
		}
		if !s.channelStillEnabled(channelID) {
			return // channel deleted or disabled since the loop was spawned
		}
		baseSeconds := effectiveInterval(cfg, probeStreak)
		// An upstream that answers /v1/models with a block/challenge page is
		// refusing the probe, not failing it. Back off to a long interval so we
		// stop rattling that door (noise for us, ban risk for the key) while a
		// recovered upstream is still found within an hour.
		if s.currentHealth(channelID).Error == domain.CategoryProbeForbidden {
			baseSeconds = probeForbiddenIntervalSeconds
		}
		delay := time.Duration(baseSeconds)*time.Second +
			time.Duration(rand.IntN(cfg.JitterSeconds+1))*time.Second
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			// Re-check right before probing: the channel may have been deleted
			// while the timer was sleeping. Without this the loop keeps probing
			// a gone channel (channel_not_found spam + orphan health rows)
			// until the process restarts.
			if !s.channelStillEnabled(channelID) {
				return
			}
			s.probeOnceContext(ctx, channelID)
			s.addJobProbeRun(channelID, s.currentHealth(channelID))
			if s.currentState(channelID) == StateOperational {
				if probeStreak < 0 {
					probeStreak = 0
				}
				if probeStreak < 1<<20 {
					probeStreak++
				}
			} else {
				if probeStreak > 0 {
					probeStreak = 0
				}
				if probeStreak > -(1 << 20) {
					probeStreak--
				}
			}
		}
	}
}

func (s *Service) currentState(channelID int64) string {
	return s.currentHealth(channelID).State
}

func (s *Service) currentHealth(channelID int64) ChannelHealth {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.status[channelID]
}

// jobFlusher folds the per-channel probe outcomes into one job_runs row per
// sweep round, then flushes it on a timer. It also drains any in-flight batch
// when the service stops.
func (s *Service) jobFlusher(ctx context.Context) {
	defer s.wg.Done()
	ticker := time.NewTicker(sweepJobFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			s.flushJobBatch()
			return
		case <-ticker.C:
			s.flushJobBatch()
		}
	}
}

// addJobProbeRun folds a single probe outcome into the current sweep round.
func (s *Service) addJobProbeRun(channelID int64, health ChannelHealth) {
	if s.db == nil {
		return
	}
	s.jobMu.Lock()
	defer s.jobMu.Unlock()
	if s.jobBatch == nil {
		s.jobBatch = &sweepJobBatch{startedAt: time.Now(), states: make(map[string]int)}
	}
	b := s.jobBatch
	b.probed++
	b.states[health.State]++
	if health.State != StateOperational {
		if len(b.failures) < maxSweepFailures {
			b.failures = append(b.failures, sweepProbeFailure{ChannelID: channelID, State: health.State, Error: health.Error})
		}
	}
}

// flushJobBatch records the accumulated sweep round as a single job_runs row.
func (s *Service) flushJobBatch() {
	if s.db == nil {
		return
	}
	s.jobMu.Lock()
	b := s.jobBatch
	s.jobBatch = nil
	s.jobMu.Unlock()
	if b == nil || b.probed == 0 {
		return
	}
	summary := map[string]any{
		"probed":      b.probed,
		"operational": b.states[StateOperational],
		"degraded":    b.states[StateDegraded],
		"error":       b.states[StateError],
		"unknown":     b.states[StateUnknown],
	}
	if len(b.failures) > 0 {
		summary["failures"] = b.failures
	}
	var runErr error
	failed := b.states[StateError]
	// A single persistently broken channel must not mark every sweep round as
	// "failed" forever — that paints the Jobs panel permanently red and drowns
	// out real outages. Only flag the round when a majority of probes errored,
	// and only with enough samples to call it a majority: channels probe on
	// their own 5-15 minute intervals, so a 5-minute flush window often holds
	// a single probe, and "1 of 1 failed" would flag the round for one flaky
	// channel (v4.27's majority check never fired for n=1). Partial failures
	// stay visible in the summary's "failures" field.
	const minSweepFailureSample = 3
	if failed > 0 && b.probed >= minSweepFailureSample && failed*2 > b.probed {
		runErr = fmt.Errorf("%d of %d probes failed", failed, b.probed)
	}
	_ = s.db.RecordJobRun("health_sweep", b.startedAt, time.Since(b.startedAt), runErr, summary)
}

// channelStillEnabled reports whether the channel still exists, is enabled, and
// has not been opted out of automatic probing. Transient store errors return
// true so a flaky DB never kills a healthy loop; a channel that is really gone
// (or newly marked probe_disabled) is picked up on the next round.
func (s *Service) channelStillEnabled(channelID int64) bool {
	if s.db == nil || s.db.Channel == nil {
		return true // tests / wiring without a channel store
	}
	ch, err := s.db.Channel.GetByID(channelID)
	if err != nil {
		log.Printf("healthsweep: check channel %d: %v", channelID, err)
		return true
	}
	return ch != nil && ch.Status == domain.StatusEnabled && !ch.ProbeDisabled
}

// probeOnce keeps the synchronous test/maintenance hook using the service's
// current lifecycle context when one exists.
func (s *Service) probeOnce(channelID int64) {
	parent, ok := s.runningContext()
	if !ok {
		parent = context.Background()
	}
	s.probeOnceContext(parent, channelID)
}

// probeOnceContext runs one bounded probe and records/grades/alerts on
// transitions.
func (s *Service) probeOnceContext(parent context.Context, channelID int64) {
	if parent == nil {
		parent = context.Background()
	}
	cfg := s.loadCfg()
	if !s.acquireProbeSlot(parent, cfg.Concurrency) {
		return
	}
	defer s.releaseProbeSlot()
	cfg = s.loadCfg()
	ctx, cancel := context.WithTimeout(parent, time.Duration(cfg.TimeoutSeconds)*time.Second)
	defer cancel()

	var result *discovery.ProbeResult
	var err error
	if s.probe == nil {
		err = errors.New("health probe unavailable")
	} else {
		result, err = s.probe.Probe(discovery.WithoutProbePersistence(ctx), channelID)
		if err == nil && result == nil {
			err = errors.New("health probe returned no result")
		}
	}
	var health ChannelHealth
	state := StateError
	latency, checkedAt := 0, time.Now()
	if err == nil {
		latency = result.LatencyMs
		state = StateOperational
		verdict := ""
		if latency > cfg.DegradedThresholdMs {
			state = StateDegraded
			verdict = domain.CategoryProbeSlow
		}
		if s.db != nil && s.db.Channel != nil {
			_ = s.db.Channel.RecordProbeSuccessWithVerdict(channelID, checkedAt, verdict)
			// A successful business probe proves network reachability; refresh
			// the connectivity verdict with the same latency so the ping badge
			// stays current without a separate network probe.
			_ = s.db.Channel.RecordPingSuccess(channelID, checkedAt, latency)
		}
		if s.db != nil && s.db.HealthHistory != nil {
			_ = s.db.HealthHistory.Append(channelID, domain.ProbeKindProbe, true, latency, verdict, checkedAt)
		}
	} else {
		category := probeCategory(err)
		// A probe racing with a channel being disabled/deleted (or newly marked
		// probe_disabled) is a configuration transition, not an outage: recording
		// it counts a bogus failure in consecutive_failures, the availability
		// summary and channel alerts. Drop the sample and leave state untouched.
		if category == "channel_disabled" || category == "channel_not_found" || !s.channelStillEnabled(channelID) {
			return
		}
		if s.db != nil && s.db.Channel != nil {
			_ = s.db.Channel.RecordProbeFailure(channelID, checkedAt, category)
		}
		if s.db != nil && s.db.HealthHistory != nil {
			_ = s.db.HealthHistory.Append(channelID, domain.ProbeKindProbe, false, 0, category, checkedAt)
		}
	}
	health = ChannelHealth{
		ChannelID: channelID,
		State:     state,
		LatencyMs: latency,
		CheckedAt: checkedAt,
	}
	if err != nil {
		health.Error = probeCategory(err)
	}

	s.mu.Lock()
	previous, existed := s.status[channelID]
	adopted := s.adoptHealthLocked(channelID, previous, existed, health)
	s.status[channelID] = adopted
	s.mu.Unlock()

	// Alert on transitions only (steady-state failures would spam; the notifier
	// throttles anyway, but the transition filter keeps the signal clean).
	if s.notifier != nil && existed && previous.State != adopted.State {
		state := adopted.State
		label := s.channelLabel(channelID)
		title := map[string]string{
			StateOperational: "渠道健康恢复",
			StateDegraded:    "渠道性能降级",
			StateError:       "渠道探测失败",
		}[state]
		level := map[string]webhook.AlertLevel{
			StateOperational: webhook.AlertInfo,
			StateDegraded:    webhook.AlertWarning,
			StateError:       webhook.AlertError,
		}[state]
		if title != "" {
			s.notifier.SendAlert(ctx, level, title,
				channelAlertText(label, probeAlertDetail(state, adopted.LatencyMs, cfg.DegradedThresholdMs, adopted.Error, previous.State)))
		}
	}
}

// adoptHealthLocked applies the state-machine debounce for a freshly probed
// sample. A single slow probe (probe_slow) is a common latency blip: without
// debouncing the channel flips Operational -> Degraded -> Operational and
// fires a "degraded"/"recovered" notification pair every time (ch27 flapped
// 57 times in 24h and 25 of its 29 degraded runs were a single sample; the
// notifier's signature includes the detail text, so its cooldown never
// suppressed them). Degraded and Operational transitions therefore require
// two consecutive samples of the new state; probe errors are adopted at once.
func (s *Service) adoptHealthLocked(channelID int64, previous ChannelHealth, existed bool, health ChannelHealth) ChannelHealth {
	if s.pendingState == nil {
		s.pendingState = make(map[int64]string)
	}
	if !existed || previous.State == health.State {
		delete(s.pendingState, channelID)
		return health
	}
	if !debouncedProbeState(previous.State, health.State) {
		delete(s.pendingState, channelID)
		return health
	}
	if s.pendingState[channelID] != health.State {
		// First sample of the new state: hold the previous state until the
		// next probe confirms it.
		s.pendingState[channelID] = health.State
		return previous
	}
	delete(s.pendingState, channelID)
	return health
}

// debouncedProbeState reports whether a state transition should wait for a
// second consecutive sample. Only Degraded <-> Operational latency blips are
// debounced; Error is always adopted immediately.
func debouncedProbeState(from, to string) bool {
	return (from == StateOperational && to == StateDegraded) ||
		(from == StateDegraded && to == StateOperational)
}

// probeAlertDetail renders the operator-facing detail line for a channel state
// transition: latency vs. threshold, probe failure category and the state the
// channel came from, so the notification can be understood on its own.
func probeAlertDetail(state string, latencyMs, thresholdMs int, errCategory string, prev string) string {
	switch state {
	case StateOperational:
		return fmt.Sprintf("已恢复 operational (延迟 %dms, 之前 %s)", latencyMs, prev)
	case StateDegraded:
		return fmt.Sprintf("延迟 %dms 超过阈值 %dms (之前 %s)", latencyMs, thresholdMs, prev)
	case StateError:
		return fmt.Sprintf("探测失败: %s (之前 %s)", errCategory, prev)
	}
	return ""
}

func (s *Service) acquireProbeSlot(ctx context.Context, limit int) bool {
	if limit < 1 {
		limit = 1
	}
	for {
		if current := s.loadCfg().Concurrency; current > 0 {
			limit = current
		}
		s.probeMu.Lock()
		if s.probeWake == nil {
			s.probeWake = make(chan struct{})
		}
		if s.probeActive < limit {
			s.probeActive++
			s.probeMu.Unlock()
			return true
		}
		wake := s.probeWake
		s.probeMu.Unlock()
		select {
		case <-ctx.Done():
			return false
		case <-wake:
		}
	}
}

func (s *Service) releaseProbeSlot() {
	s.probeMu.Lock()
	if s.probeActive > 0 {
		s.probeActive--
	}
	s.wakeProbeWaitersLocked()
	s.probeMu.Unlock()
}

func (s *Service) wakeProbeWaiters() {
	s.probeMu.Lock()
	s.wakeProbeWaitersLocked()
	s.probeMu.Unlock()
}

func (s *Service) wakeProbeWaitersLocked() {
	if s.probeWake != nil {
		close(s.probeWake)
	}
	s.probeWake = make(chan struct{})
}

// probeCategory maps a discovery error to a stable redacted category.
func probeCategory(err error) string {
	if err == nil {
		return ""
	}
	var dErr *discovery.Error
	if errors.As(err, &dErr) && dErr.Category != "" {
		return dErr.Category
	}
	return "upstream_failure"
}

// channelLabel renders "11 名称" for operator notifications so a message can be
// understood without opening the admin UI. The name is best-effort: a missing
// or unreadable channel falls back to the bare id.
func (s *Service) channelLabel(channelID int64) string {
	label := strconv.FormatInt(channelID, 10)
	if s.db != nil && s.db.Channel != nil {
		if ch, err := s.db.Channel.GetByID(channelID); err == nil && ch != nil && ch.Name != "" {
			label += " " + ch.Name
		}
	}
	return label
}

func channelAlertText(label, detail string) string {
	return "渠道 #" + label + ": " + detail
}
