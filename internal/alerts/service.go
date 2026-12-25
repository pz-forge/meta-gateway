// Package alerts evaluates configurable alert rules (metric/operator/
// threshold/window/sustained) on a fixed tick and delivers fired alerts
// through the webhook notifier (webhook/bark/serverchan/telegram/smtp).
package alerts

import (
	"context"
	"fmt"
	"log"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/webhook"
)

// TickInterval is the rule evaluation cadence.
const TickInterval = 60 * time.Second

// Supported metrics (all computed from tables the gateway already maintains).
const (
	MetricChannelAvailability = "channel_availability" // min per-channel availability (0..1) over window
	MetricRequestFailRate     = "request_fail_rate"    // failed requests / total over window (0..1)
	MetricChannelError        = "channel_error"        // 1 when any channel's latest probe failed
	MetricErrorRate           = "error_rate"           // alias of request_fail_rate
	// Model-change gauges from the upstream-diff ledger. Pending removals
	// with impacted routes are the ones actively breaking or about to break
	// routing; candidate-list churn stays silent unless a rule asks for it.
	MetricModelChangeRemoved = "model_change_removed"
	MetricModelChangeRoutes  = "model_change_affected_routes"
	// MetricFailoverRate is the reliability-adjacent gauge: share of requests
	// that needed more than one upstream attempt. request_fail_rate stays near
	// zero while failover quietly rescues every request, so a degrading upstream
	// only shows up here — before users start seeing latency or errors.
	MetricFailoverRate = "failover_rate"
	// MetricSpendWindow is the money gauge: total metered cost over the rule's
	// window (default 24h). The gateway had no alert on spend at all — a runaway
	// agent loop or a leaked key only showed up on the next day's bill.
	MetricSpendWindow = "spend_window"
)

// MetricDescriptions documents each metric for the admin UI.
var MetricDescriptions = map[string]string{
	MetricChannelAvailability: "lowest channel availability over the window (0..1, from health probes)",
	MetricRequestFailRate:     "share of relay requests that failed over the window (0..1, from proxy logs)",
	MetricChannelError:        "1 when any enabled channel's latest probe failed, else 0",
	MetricErrorRate:           "alias of request_fail_rate",
	MetricModelChangeRemoved:  "count of pending suspected removals from upstream model syncs",
	MetricModelChangeRoutes:   "count of routes impacted by pending suspected removals",
	MetricFailoverRate:        "share of relay requests that needed a failover (more than one upstream attempt) over the window (0..1, from proxy logs)",
	MetricSpendWindow:         "total metered cost over the window (currency, from usage records)",
}

// Operator semantics.
var validOperators = map[string]bool{
	"gt": true, "gte": true, "lt": true, "lte": true, "eq": true, "neq": true,
}

// delivery is the subset of the webhook notifier the evaluator needs.
// SendAlertResult carries the delivery diagnosis stored in alert_events.
type delivery interface {
	SendAlertResult(ctx context.Context, level webhook.AlertLevel, title, message string) webhook.AlertResult
}

// Service evaluates alert rules on a tick.
type Service struct {
	db       *store.DB
	notifier delivery
	now      func() time.Time

	mu sync.Mutex
	// sustainedSince tracks per-rule first-tick time of the firing condition.
	sustainedSince map[int64]time.Time
	// lastFiredAt tracks per-rule cooldown expiry.
	lastFiredAt map[int64]time.Time
	// lastEvent tracks the most recent persisted event per rule so identical
	// repeats can follow repeat_after_seconds instead of the shorter cooldown.
	lastEvent map[int64]store.AlertEvent
	// lastRepeatKey holds the repeat-suppression key per rule: a stable content
	// fingerprint for count-style metrics (whose rendered message embeds a
	// rolling count) and the rendered message otherwise. It is kept separate
	// from lastEvent.Message, which stays human-readable for the console.
	lastRepeatKey map[int64]string
}

// New creates the evaluator. notifier may be nil (rules still evaluate, but
// alerts are dropped).
func New(db *store.DB, notifier delivery) *Service {
	svc := &Service{
		db:             db,
		notifier:       notifier,
		now:            time.Now,
		sustainedSince: make(map[int64]time.Time),
		lastFiredAt:    make(map[int64]time.Time),
		lastEvent:      make(map[int64]store.AlertEvent),
		lastRepeatKey:  make(map[int64]string),
	}
	// Restore per-rule cooldown from persisted events so a restart does not
	// re-fire alerts that were just delivered.
	if db != nil {
		if times, err := db.LatestAlertEventTimes(); err != nil {
			log.Printf("alerts: restore cooldown state: %v", err)
		} else {
			for ruleID, firedAt := range times {
				svc.lastFiredAt[ruleID] = firedAt
			}
		}
		if events, err := db.LatestAlertEvents(); err != nil {
			log.Printf("alerts: restore last event state: %v", err)
		} else {
			svc.lastEvent = events
			for ruleID, ev := range events {
				// An undelivered event never consumed the repeat window; leaving
				// its key restored would suppress the retry after a restart.
				if ev.Delivered {
					svc.lastRepeatKey[ruleID] = ev.Message
				}
			}
			// Several metrics use a content fingerprint as their repeat key
			// instead of the rendered message (which embeds rolling counts,
			// percentages and probe timestamps). Recompute it now so a restart
			// does not re-deliver an alert that repeat_after_seconds should
			// have absorbed on the very next Tick.
			if rules, err := db.AlertRule.List(); err == nil {
				for _, rule := range rules {
					if ev, ok := events[rule.ID]; ok && ev.Delivered {
						svc.lastRepeatKey[rule.ID] = svc.repeatKey(rule, ev.Message)
					}
				}
			}
		}
	}
	return svc
}

// Tick evaluates all enabled rules once. Callers run it on a fixed cadence.
func (s *Service) Tick(ctx context.Context) {
	rules, err := s.db.AlertRule.ListEnabled()
	if err != nil {
		log.Printf("alerts: list rules: %v", err)
		return
	}
	if len(rules) == 0 {
		return
	}
	metrics := s.computeMetrics(ctx, rules)
	now := s.now()

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, rule := range rules {
		value, ok := metrics[rule.Metric]
		if !ok {
			continue
		}
		if !evalOperator(rule.Operator, value, rule.Threshold) {
			delete(s.sustainedSince, rule.ID)
			// The rule stopped firing: the incident is over. Drop the repeat
			// baseline too, otherwise a later outage of a channel that has since
			// recovered looks like a subset of the old set and stays silent for
			// the whole repeat_after_seconds window.
			delete(s.lastRepeatKey, rule.ID)
			continue
		}
		// Condition holds this tick: track its first-tick for sustained gating.
		start, exists := s.sustainedSince[rule.ID]
		if !exists {
			s.sustainedSince[rule.ID] = now
			start = now
		}
		sustained := time.Duration(rule.SustainedSeconds) * time.Second
		if now.Sub(start) < sustained {
			continue
		}
		// Sustained reached: respect the per-rule cooldown.
		last, fired := s.lastFiredAt[rule.ID]
		if fired && now.Sub(last) < time.Duration(rule.CooldownSeconds)*time.Second {
			continue
		}
		message := s.alertMessage(rule, value)
		// Optional repeat suppression: when the alert content is unchanged from
		// the previous event, wait repeat_after_seconds before notifying again.
		// Changed detail/value crosses the normal cooldown path.
		repeatKey := s.repeatKey(rule, message)
		if rule.RepeatAfterSeconds > 0 && fired {
			if lastKey, ok := s.lastRepeatKey[rule.ID]; ok && repeatKeyUnchanged(rule.Metric, lastKey, repeatKey) {
				if now.Sub(last) < time.Duration(rule.RepeatAfterSeconds)*time.Second {
					continue
				}
			}
		}
		s.lastFiredAt[rule.ID] = now
		delivered := false
		deliveryErr := ""
		if s.notifier != nil {
			res := s.notifier.SendAlertResult(ctx, webhook.AlertLevel(rule.Level), fmt.Sprintf("告警规则: %s", rule.Name), message)
			delivered = res.Delivered
			if !delivered {
				deliveryErr = res.Reason
				if deliveryErr == "" {
					deliveryErr = "delivery_failed"
				}
			}
		} else {
			deliveryErr = "no_notifier"
		}
		event := &store.AlertEvent{
			RuleID:        rule.ID,
			RuleName:      rule.Name,
			Metric:        rule.Metric,
			Operator:      rule.Operator,
			Value:         value,
			Threshold:     rule.Threshold,
			Level:         rule.Level,
			Message:       message,
			FiredAt:       now,
			Delivered:     delivered,
			DeliveryError: deliveryErr,
		}
		if err := s.db.InsertAlertEvent(event); err != nil {
			log.Printf("alerts: record event for rule %q: %v", rule.Name, err)
		} else {
			s.lastEvent[rule.ID] = *event
		}
		if delivered || s.notifier == nil {
			s.lastRepeatKey[rule.ID] = repeatKey
		} else {
			// Delivery failed: do not let the repeat window swallow the retry.
			// Clearing the baseline makes the next cooldown tick attempt delivery
			// again (cooldown still bounds the retry rate).
			delete(s.lastRepeatKey, rule.ID)
		}
		log.Printf("alerts: rule %q fired metric=%s value=%.3f threshold=%s %.3f delivered=%v reason=%q",
			rule.Name, rule.Metric, value, rule.Operator, rule.Threshold, delivered, deliveryErr)
	}
}

// Run loops Tick every TickInterval until ctx is cancelled.
func (s *Service) Run(ctx context.Context) {
	ticker := time.NewTicker(TickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Tick(ctx)
		}
	}
}

// computeMetrics gathers every metric referenced by the enabled rules.
func (s *Service) computeMetrics(ctx context.Context, rules []store.AlertRule) map[string]float64 {
	out := make(map[string]float64, 4)
	want := func(name string) bool {
		for _, r := range rules {
			if r.Metric == name {
				return true
			}
		}
		return false
	}
	if want(MetricChannelAvailability) {
		out[MetricChannelAvailability] = s.computeMinAvailability(rules)
	}
	if want(MetricRequestFailRate) || want(MetricErrorRate) {
		out[MetricRequestFailRate] = s.computeRequestFailRate(rules)
		out[MetricErrorRate] = out[MetricRequestFailRate]
	}
	if want(MetricChannelError) {
		out[MetricChannelError] = s.computeChannelError()
	}
	if want(MetricSpendWindow) {
		out[MetricSpendWindow] = s.computeSpendWindow(rules)
	}
	if want(MetricFailoverRate) {
		out[MetricFailoverRate] = s.computeFailoverRate(rules)
	}
	if want(MetricModelChangeRemoved) || want(MetricModelChangeRoutes) {
		removed, routes, _, err := s.windowedModelChanges(rules)
		if err != nil {
			log.Printf("alerts: model change metrics: %v", err)
		} else {
			out[MetricModelChangeRemoved] = float64(removed)
			out[MetricModelChangeRoutes] = float64(routes)
		}
	}
	return out
}

// probeFailureConfirmations is how many consecutive failed probes a channel
// must have before channel_error counts it. A single transient timeout that
// recovers on the next sweep should not page an operator.
const probeFailureConfirmations = 2

// availabilityMinFailures is how many failed probes a channel needs inside the
// rule window before its availability may drag channel_availability below the
// threshold. Without it any single hiccup in a 6-probe half hour trips 0.95.
const availabilityMinFailures = 2

// modelChangeWindow mirrors the rule's window, defaulting to 24h. Pending
// removals older than the window stay visible in the panel but stop re-firing
// the model_change_* alerts every sweep.
func modelChangeWindow(rules []store.AlertRule) time.Duration {
	for _, r := range rules {
		if (r.Metric == MetricModelChangeRemoved || r.Metric == MetricModelChangeRoutes) && r.WindowSeconds > 0 {
			return time.Duration(r.WindowSeconds) * time.Second
		}
	}
	return 24 * time.Hour
}

// confirmedRemovedChanges returns every pending, confirmed removal regardless
// of when it was detected. Callers that need freshness apply their own window.
func (s *Service) confirmedRemovedChanges() ([]store.ModelChange, error) {
	changes, err := s.db.ModelChanges()
	if err != nil {
		return nil, err
	}
	items := make([]store.ModelChange, 0)
	for _, it := range changes.Items {
		if it.Kind != "removed" || it.Status != "pending" || !it.Confirmed {
			continue
		}
		items = append(items, it)
	}
	return items, nil
}

// windowedModelChanges returns the confirmed pending removals detected inside
// the rule window, their count, and the number of distinct routes they would
// affect. A removal only counts once it has been missing from
// store.ModelChangeConfirmSynces consecutive complete snapshots (Confirmed):
// a single flaky /v1/models answer must not page anyone.
func (s *Service) windowedModelChanges(rules []store.AlertRule) (int, int, []store.ModelChange, error) {
	window := modelChangeWindow(rules)
	since := s.now().Add(-window)
	confirmed, err := s.confirmedRemovedChanges()
	if err != nil {
		return 0, 0, nil, err
	}
	removed := 0
	routes := map[int64]struct{}{}
	items := make([]store.ModelChange, 0)
	for _, it := range confirmed {
		at, err := time.Parse(time.RFC3339Nano, it.DetectedAt)
		if err != nil || at.Before(since) {
			continue
		}
		removed++
		for _, m := range it.Members {
			routes[m.RouteID] = struct{}{}
		}
		items = append(items, it)
	}
	return removed, len(routes), items, nil
}

// modelChangeFingerprint returns a stable repeat-suppression key for the
// model_change rules: the sorted set of channel IDs with at least one pending
// confirmed removal. It deliberately ignores which models are missing, how
// many, and — unlike the metric value — the rule window: the set has to stay
// put while the 24h window slides, otherwise a channel dropping out of the
// window flips the key and re-fires the alert every cooldown. The same set of
// affected channels yields the same key, so an upstream that keeps dropping
// different models re-pages once per repeat window rather than every tick; a
// newly affected channel still changes the key and fires.
func (s *Service) modelChangeFingerprint() string {
	items, err := s.confirmedRemovedChanges()
	if err != nil {
		return ""
	}
	channels := make(map[int64]struct{}, len(items))
	for _, it := range items {
		channels[it.ChannelID] = struct{}{}
	}
	ids := make([]int64, 0, len(channels))
	for id := range channels {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return joinChannelIDs(ids)
}

// joinChannelIDs renders a channel ID set as the stable fingerprint form
// ("3|17|29") shared by the repeat-suppression keys.
func joinChannelIDs(ids []int64) string {
	keys := make([]string, 0, len(ids))
	for _, id := range ids {
		keys = append(keys, strconv.FormatInt(id, 10))
	}
	return strings.Join(keys, "|")
}

// repeatKey returns the key repeat_after_seconds compares across ticks. Most
// metrics use the rendered message, but messages that embed rolling numbers
// (windowed counts, availability percentages, consecutive-failure counts,
// probe timestamps) change on every sweep even while the same channels stay
// broken — which would defeat repeat suppression and re-page every cooldown.
// For those metrics the key is the sorted set of affected channels instead:
// the same set stays quiet for repeat_after_seconds, a newly affected channel
// changes the key and fires immediately.
func (s *Service) repeatKey(rule store.AlertRule, message string) string {
	switch rule.Metric {
	case MetricModelChangeRemoved, MetricModelChangeRoutes:
		return s.modelChangeFingerprint()
	case MetricChannelError:
		return joinChannelIDs(s.confirmedFailingChannelIDs())
	case MetricChannelAvailability:
		return s.availabilityFingerprint(rule)
	}
	return message
}

// repeatKeyUnchanged reports whether the latest repeat key carries no new
// information compared with the last notified one. For message-keyed metrics
// it is plain equality. For the channel-set metrics a key that is a subset of
// the last notified set is also unchanged: when a flaky channel recovers (or
// ages out of the window) the set shrinks, and treating that as new content
// re-paged every still-failing channel on the next cooldown — a known dead
// channel then notified hourly despite repeat_after_seconds=86400. A newly
// affected channel is not a subset, so it still fires immediately.
func repeatKeyUnchanged(metric, lastKey, repeatKey string) bool {
	if lastKey == repeatKey {
		return true
	}
	switch metric {
	case MetricModelChangeRemoved, MetricModelChangeRoutes, MetricChannelError, MetricChannelAvailability:
	default:
		return false
	}
	if lastKey == "" || repeatKey == "" {
		return false
	}
	seen := make(map[string]struct{})
	for _, id := range strings.Split(lastKey, "|") {
		seen[id] = struct{}{}
	}
	for _, id := range strings.Split(repeatKey, "|") {
		if _, ok := seen[id]; !ok {
			return false
		}
	}
	return true
}

// computeMinAvailability returns the lowest per-channel availability over the
// rule's window (default 24h); 1 when no probes exist.
func (s *Service) computeMinAvailability(rules []store.AlertRule) float64 {
	window := 24 * time.Hour
	for _, r := range rules {
		if r.Metric == MetricChannelAvailability && r.WindowSeconds > 0 {
			window = time.Duration(r.WindowSeconds) * time.Second
			break
		}
	}
	summaries, err := s.db.HealthHistory.Summaries(s.now().Add(-window))
	if err != nil || len(summaries) == 0 {
		return 1
	}
	enabled := s.enabledChannelIDs()
	min := 1.0
	for _, sum := range summaries {
		if !enabled[sum.ChannelID] {
			continue
		}
		if sum.Total-sum.OK < availabilityMinFailures {
			continue
		}
		if sum.Availability < min {
			min = sum.Availability
		}
	}
	return min
}

// enabledChannelIDs returns the set of channels currently in the enabled state.
// The channel_availability rule only cares about channels that are actually in
// the serving rotation: an already disabled/auto-disabled channel has no
// traffic to protect, and its windowed probe availability is trivially low, so
// counting it just re-fires "可用性过低" every window for a channel the operator
// was already told is out of rotation (recovery probing keeps its history hot).
// Such channels re-enter the rule the moment they are re-enabled.
func (s *Service) enabledChannelIDs() map[int64]bool {
	ids := map[int64]bool{}
	channels, err := s.db.Channel.ListEnabled()
	if err != nil {
		return ids
	}
	for _, ch := range channels {
		ids[ch.ID] = true
	}
	return ids
}

// availabilityFingerprint returns the sorted set of qualifying channels whose
// windowed probe availability is below the rule threshold. It is the stable
// part of the channel_availability message: percentages and ok/total counts
// shift with every sweep and window roll.
func (s *Service) availabilityFingerprint(rule store.AlertRule) string {
	window := 24 * time.Hour
	if rule.WindowSeconds > 0 {
		window = time.Duration(rule.WindowSeconds) * time.Second
	}
	summaries, err := s.db.HealthHistory.Summaries(s.now().Add(-window))
	if err != nil {
		return ""
	}
	enabled := s.enabledChannelIDs()
	var ids []int64
	for _, sum := range summaries {
		if !enabled[sum.ChannelID] {
			continue
		}
		if sum.Total-sum.OK < availabilityMinFailures {
			continue
		}
		if sum.Availability < rule.Threshold {
			ids = append(ids, sum.ChannelID)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return joinChannelIDs(ids)
}

// computeRequestFailRate returns failed/total relay requests over the window.
func (s *Service) computeRequestFailRate(rules []store.AlertRule) float64 {
	window := time.Hour
	for _, r := range rules {
		if (r.Metric == MetricRequestFailRate || r.Metric == MetricErrorRate) && r.WindowSeconds > 0 {
			window = time.Duration(r.WindowSeconds) * time.Second
			break
		}
	}
	since := s.now().Add(-window)
	total, failed := s.db.ProxyLog.FailRate(since)
	if total == 0 {
		return 0
	}
	return float64(failed) / float64(total)
}

// computeFailoverRate returns the share of relay requests that needed more than
// one upstream attempt over the failover_rate rule window.
func (s *Service) computeFailoverRate(rules []store.AlertRule) float64 {
	window := time.Hour
	for _, r := range rules {
		if r.Metric == MetricFailoverRate && r.WindowSeconds > 0 {
			window = time.Duration(r.WindowSeconds) * time.Second
			break
		}
	}
	total, failedOver := s.db.ProxyLog.FailoverRate(s.now().Add(-window))
	if total == 0 {
		return 0
	}
	return float64(failedOver) / float64(total)
}

// confirmedFailingChannelIDs returns the sorted IDs of enabled channels whose
// latest probe failed (a real failure verdict, not probe_slow/probe_forbidden)
// and that have failed probeFailureConfirmations probes in a row.
func (s *Service) confirmedFailingChannelIDs() []int64 {
	rows, err := s.db.Query(`SELECT id, last_probe_error FROM channels WHERE status = 'enabled' AND last_probe_error <> '' ORDER BY id`)
	if err != nil {
		return nil
	}
	var candidates []int64
	for rows.Next() {
		var id int64
		var verdict string
		if err := rows.Scan(&id, &verdict); err != nil {
			continue
		}
		if verdict == domain.CategoryProbeSlow || verdict == domain.CategoryProbeForbidden {
			continue
		}
		candidates = append(candidates, id)
	}
	rows.Close()
	var ids []int64
	for _, id := range candidates {
		n, err := s.db.HealthHistory.ConsecutiveFailures(id)
		if err != nil {
			continue
		}
		if n >= probeFailureConfirmations {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// computeChannelError reports 1 when any enabled channel's latest probe
// failed (probe error present and not the probe_slow verdict) and has failed
// at least probeFailureConfirmations probes in a row.
func (s *Service) computeChannelError() float64 {
	if len(s.confirmedFailingChannelIDs()) > 0 {
		return 1
	}
	return 0
}

// maxDetailItems caps each detail list so a noisy incident still fits in one
// Telegram / Bark message.
const maxDetailItems = 10

// alertMessage renders a fired rule together with the context an operator
// needs to recognise the failure: which channels are involved, how bad it is
// and what is affected. Without this the notification is just a number.
func (s *Service) alertMessage(rule store.AlertRule, value float64) string {
	msg := fmt.Sprintf("规则 %q 触发: %s = %.3f (阈值 %s %.3f)", rule.Name, rule.Metric, value, rule.Operator, rule.Threshold)
	detail := s.ruleDetail(rule)
	if detail == "" {
		return msg
	}
	return msg + "\n" + detail
}

// ruleDetail builds the per-metric context lines for a fired rule.
func (s *Service) ruleDetail(rule store.AlertRule) string {
	switch rule.Metric {
	case MetricChannelError:
		return s.channelErrorDetail()
	case MetricChannelAvailability:
		return s.lowAvailabilityDetail(rule)
	case MetricRequestFailRate, MetricErrorRate:
		return s.failRateDetail(rule)
	case MetricFailoverRate:
		return s.failoverRateDetail(rule)
	case MetricModelChangeRemoved, MetricModelChangeRoutes:
		return s.modelChangeDetail(rule)
	case MetricSpendWindow:
		return s.spendWindowDetail(rule)
	}
	return ""
}

// detailBlock joins lines into a bulleted block, capping the list so one very
// broken metric cannot blow past the webhook message limit.
func detailBlock(header string, lines []string) string {
	if len(lines) == 0 {
		return ""
	}
	extra := 0
	if len(lines) > maxDetailItems {
		extra = len(lines) - maxDetailItems
		lines = lines[:maxDetailItems]
	}
	out := header + ":\n- " + strings.Join(lines, "\n- ")
	if extra > 0 {
		out += fmt.Sprintf("\n- …另有 %d 项", extra)
	}
	return out
}

func (s *Service) channelNames() map[int64]string {
	names := map[int64]string{}
	channels, err := s.db.Channel.List()
	if err != nil {
		return names
	}
	for _, ch := range channels {
		names[ch.ID] = ch.Name
	}
	return names
}

// channelErrorDetail lists the enabled channels whose latest probe failed,
// including the failure category and when it was last probed.
func (s *Service) channelErrorDetail() string {
	rows, err := s.db.Query(
		`SELECT id, name, COALESCE(last_probe_error, ''), COALESCE(last_probe_at, '')
		 FROM channels
		 WHERE status = 'enabled' AND last_probe_error <> ''
		   AND last_probe_error <> ? AND last_probe_error <> ?
		 ORDER BY id`, domain.CategoryProbeSlow, domain.CategoryProbeForbidden)
	if err != nil {
		return ""
	}
	defer rows.Close()
	type row struct {
		id                      int64
		name, verdict, probedAt string
	}
	var failed []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.name, &r.verdict, &r.probedAt); err != nil {
			continue
		}
		failed = append(failed, r)
	}
	rows.Close()
	var lines []string
	for _, r := range failed {
		n, err := s.db.HealthHistory.ConsecutiveFailures(r.id)
		if err != nil || n < probeFailureConfirmations {
			continue
		}
		line := fmt.Sprintf("渠道 #%d %s: 探测失败 (%s，连续 %d 次)", r.id, r.name, r.verdict, n)
		if t, err := time.Parse(time.RFC3339Nano, r.probedAt); err == nil {
			line += "，最近探测 " + t.UTC().Format("01-02 15:04 MST")
		}
		lines = append(lines, line)
	}
	return detailBlock("失败渠道", lines)
}

// lowAvailabilityDetail lists the channels with the lowest probe availability
// over the rule's window.
func (s *Service) lowAvailabilityDetail(rule store.AlertRule) string {
	window := 24 * time.Hour
	if rule.WindowSeconds > 0 {
		window = time.Duration(rule.WindowSeconds) * time.Second
	}
	summaries, err := s.db.HealthHistory.Summaries(s.now().Add(-window))
	if err != nil || len(summaries) == 0 {
		return ""
	}
	enabled := s.enabledChannelIDs()
	qualifying := make([]store.ChannelHealthSummary, 0, len(summaries))
	for _, sum := range summaries {
		if !enabled[sum.ChannelID] {
			continue
		}
		if sum.Total-sum.OK < availabilityMinFailures {
			continue
		}
		qualifying = append(qualifying, sum)
	}
	sort.Slice(qualifying, func(i, j int) bool {
		if qualifying[i].Availability != qualifying[j].Availability {
			return qualifying[i].Availability < qualifying[j].Availability
		}
		return qualifying[i].ChannelID < qualifying[j].ChannelID
	})
	names := s.channelNames()
	var lines []string
	for _, sum := range qualifying {
		if sum.Availability >= rule.Threshold && len(lines) > 0 {
			break
		}
		name := names[sum.ChannelID]
		lines = append(lines, fmt.Sprintf("渠道 #%d %s: 可用性 %.1f%% (%d/%d 次探测成功)",
			sum.ChannelID, name, sum.Availability*100, sum.OK, sum.Total))
	}
	return detailBlock(fmt.Sprintf("可用性最低的渠道 (窗口 %s)", humanWindow(window)), lines)
}

// failRateDetail shows the request/failure counts behind request_fail_rate
// plus the channels and error kinds that produced the failures.
func (s *Service) failRateDetail(rule store.AlertRule) string {
	window := time.Hour
	if rule.WindowSeconds > 0 {
		window = time.Duration(rule.WindowSeconds) * time.Second
	}
	since := s.now().Add(-window)
	total, failed := s.db.ProxyLog.FailRate(since)
	if total == 0 {
		return ""
	}
	lines := []string{fmt.Sprintf("窗口内请求 %d 次，失败 %d 次", total, failed)}
	if top, err := s.db.ProxyLog.TopFailingChannels(since, 5); err == nil {
		for _, st := range top {
			label := fmt.Sprintf("#%d", st.ChannelID)
			if st.ChannelName != "" {
				label += " " + st.ChannelName
			}
			lines = append(lines, fmt.Sprintf("失败最多的渠道: %s (%d 次)", label, st.Failed))
		}
	}
	if briefs, err := s.db.ProxyLog.TopFailBriefs(since, 3); err == nil {
		for _, b := range briefs {
			lines = append(lines, fmt.Sprintf("常见错误: %s (%d 次)", b.Brief, b.Count))
		}
	}
	return detailBlock(fmt.Sprintf("失败概况 (窗口 %s)", humanWindow(window)), lines)
}

// failoverRateDetail lists how many requests bounced and which channels they
// were retried away from, so a silent degradation names the culprit upstream.
func (s *Service) failoverRateDetail(rule store.AlertRule) string {
	window := time.Hour
	if rule.WindowSeconds > 0 {
		window = time.Duration(rule.WindowSeconds) * time.Second
	}
	since := s.now().Add(-window)
	total, failedOver := s.db.ProxyLog.FailoverRate(since)
	if total == 0 {
		return ""
	}
	lines := []string{fmt.Sprintf("窗口内请求 %d 次，其中 %d 次发生故障转移", total, failedOver)}
	if top, err := s.db.ProxyLog.TopFailoverSources(since, 5); err == nil {
		for _, st := range top {
			label := fmt.Sprintf("#%d", st.ChannelID)
			if st.ChannelName != "" {
				label += " " + st.ChannelName
			}
			lines = append(lines, fmt.Sprintf("被换下的渠道: %s (%d 次)", label, st.Failed))
		}
	}
	return detailBlock(fmt.Sprintf("故障转移概况 (窗口 %s)", humanWindow(window)), lines)
}

// spendWindow returns the rule's window, defaulting to a day: spend alerts are// about "what is this costing me", and anything shorter just reports normal
// traffic as an alarm.
func spendWindow(rule store.AlertRule) time.Duration {
	if rule.WindowSeconds > 0 {
		return time.Duration(rule.WindowSeconds) * time.Second
	}
	return 24 * time.Hour
}

// computeSpendWindow sums the metered cost over the rule's window.
func (s *Service) computeSpendWindow(rules []store.AlertRule) float64 {
	window := 24 * time.Hour
	for _, r := range rules {
		if r.Metric == MetricSpendWindow && r.WindowSeconds > 0 {
			window = time.Duration(r.WindowSeconds) * time.Second
			break
		}
	}
	since := s.now().Add(-window)
	summary, err := s.db.Usage.SummarySince(store.UsageScope{}, &since)
	if err != nil {
		log.Printf("alerts: spend window: %v", err)
		return 0
	}
	return summary.Cost
}

// spendWindowDetail explains where the money went: totals, then the models and
// keys that burned the most inside the same window.
func (s *Service) spendWindowDetail(rule store.AlertRule) string {
	window := spendWindow(rule)
	since := s.now().Add(-window)
	summary, err := s.db.Usage.SummarySince(store.UsageScope{}, &since)
	if err != nil {
		return ""
	}
	lines := []string{
		fmt.Sprintf("窗口内 %d 次请求，花费 %.4f", summary.RequestCount, summary.Cost),
		fmt.Sprintf("tokens: 输入 %d / 输出 %d / 缓存读 %d", summary.PromptTokens, summary.CompletionTokens, summary.CacheReadTokens),
	}
	if models, err := s.db.Usage.TopModels(store.UsageScope{}, &since, nil, 5); err == nil {
		for _, m := range models {
			if m.Cost <= 0 {
				continue
			}
			lines = append(lines, fmt.Sprintf("花费最高的模型: %s (%.4f, %d 次请求)", m.Model, m.Cost, m.Requests))
		}
	}
	return detailBlock(fmt.Sprintf("花费概况 (窗口 %s)", humanWindow(window)), lines)
}

// modelChangeDetail lists the pending upstream removals inside the rule
// window that triggered the model_change_* gauges, with the routes they would
// break.
func (s *Service) modelChangeDetail(rule store.AlertRule) string {
	window := modelChangeWindow([]store.AlertRule{rule})
	_, _, items, err := s.windowedModelChanges([]store.AlertRule{rule})
	if err != nil {
		return ""
	}
	var lines []string
	for _, it := range items {
		label := fmt.Sprintf("#%d", it.ChannelID)
		if it.ChannelName != "" {
			label += " " + it.ChannelName
		}
		line := fmt.Sprintf("渠道 %s: 模型 %s 已消失（连续缺失 %d 次）", label, it.ModelName, it.MissCount)
		if len(it.Members) > 0 {
			routes := make([]string, 0, len(it.Members))
			for _, m := range it.Members {
				routes = append(routes, m.RouteName)
			}
			line += fmt.Sprintf("，影响路由: %s", strings.Join(routes, ", "))
		}
		lines = append(lines, line)
	}
	return detailBlock(fmt.Sprintf("已确认移除的模型 (窗口 %s，连续缺失 ≥%d 次)", humanWindow(window), store.ModelChangeConfirmSynces), lines)
}

func humanWindow(d time.Duration) string {
	switch {
	case d%time.Hour == 0 && d >= time.Hour:
		return fmt.Sprintf("%dh", int(d/time.Hour))
	case d%time.Minute == 0:
		return fmt.Sprintf("%dm", int(d/time.Minute))
	default:
		return d.String()
	}
}

// evalOperator compares value to threshold.
func evalOperator(op string, value, threshold float64) bool {
	switch op {
	case "gt":
		return value > threshold
	case "gte":
		return value >= threshold
	case "lt":
		return value < threshold
	case "lte":
		return value <= threshold
	case "eq":
		return value == threshold
	case "neq":
		return value != threshold
	}
	return false
}

// ValidateRule checks a rule's fields and normalizes them (mirrors the admin
// endpoint validation so the UI gets the same errors).
func ValidateRule(r *store.AlertRule) error {
	if r.Name == "" {
		return fmt.Errorf("name is required")
	}
	if _, ok := MetricDescriptions[r.Metric]; !ok {
		return fmt.Errorf("unknown metric %q (supported: %s)", r.Metric, sortedMetricNames())
	}
	if !validOperators[r.Operator] {
		return fmt.Errorf("unknown operator %q (supported: gt/gte/lt/lte/eq/neq)", r.Operator)
	}
	if r.WindowSeconds <= 0 {
		r.WindowSeconds = 3600
	}
	if r.WindowSeconds > 24*3600*30 {
		return fmt.Errorf("window_seconds too large (max 30 days)")
	}
	if r.RepeatAfterSeconds < 0 {
		return fmt.Errorf("repeat_after_seconds must be >= 0")
	}
	if r.RepeatAfterSeconds > 24*3600*30 {
		return fmt.Errorf("repeat_after_seconds too large (max 30 days)")
	}
	return nil
}

func sortedMetricNames() string {
	names := make([]string, 0, len(MetricDescriptions))
	for name := range MetricDescriptions {
		names = append(names, name)
	}
	sort.Strings(names)
	out := ""
	for i, name := range names {
		if i > 0 {
			out += ", "
		}
		out += name
	}
	return out
}
