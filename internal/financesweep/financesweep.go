// Package financesweep wires operational alerts (balance low / token expired /
// checkin failed / request failures) and the scheduled daily summary into the
// multi-channel notifier.
package financesweep

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/lan/meta-gateway/internal/account"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/textclip"
	"github.com/lan/meta-gateway/internal/webhook"
)

// Sweep is the proactive background health sweep: it periodically refreshes
// the finance overview (balance-low alerts) and probes every channel's access
// token (token-expired alerts) so those alerts fire without an operator
// visiting the admin pages.
type Sweep struct {
	account     FinanceProber
	notifier    *webhook.Notifier
	mu          sync.RWMutex
	interval    time.Duration
	updateCh    chan struct{}
	lifecycleMu sync.Mutex
	started     bool
	stopped     bool
	ctx         context.Context
	cancel      context.CancelFunc
	done        chan struct{}
}

// FinanceProber is the subset of the account service the sweep needs.
type FinanceProber interface {
	FinanceOverview(ctx context.Context) ([]account.FinanceItem, error)
	ProbeAll(ctx context.Context) ([]account.ProbeAllItem, error)
}

// NewSweep creates the background sweep. interval <= 0 disables it.
func NewSweep(account FinanceProber, notifier *webhook.Notifier, interval time.Duration) *Sweep {
	return &Sweep{account: account, notifier: notifier, interval: interval, updateCh: make(chan struct{}, 1), done: make(chan struct{})}
}

// Start launches the sweep loop. The goroutine always runs so a later
// SetInterval can start an initially disabled sweep without a restart.
func (s *Sweep) Start() {
	s.lifecycleMu.Lock()
	if s.started || s.stopped {
		s.lifecycleMu.Unlock()
		return
	}
	s.started = true
	s.ctx, s.cancel = context.WithCancel(context.Background())
	ctx := s.ctx
	s.lifecycleMu.Unlock()
	go func() {
		defer close(s.done)
		ticker := s.newTicker()
		defer func() {
			if ticker != nil {
				ticker.Stop()
			}
		}()
		for {
			select {
			case <-s.updateCh:
				if ticker != nil {
					ticker.Stop()
				}
				ticker = s.newTicker()
			case <-s.tick(ticker):
				s.runOnce(ctx)
			case <-ctx.Done():
				return
			}
		}
	}()
}

// SetInterval hot-reloads the sweep cadence (<= 0 pauses the loop).
func (s *Sweep) SetInterval(interval time.Duration) {
	s.mu.Lock()
	s.interval = interval
	s.mu.Unlock()
	select {
	case s.updateCh <- struct{}{}:
	default:
	}
}

// Stop halts the sweep loop. Idempotent: a second call is a no-op.
func (s *Sweep) Stop() {
	s.lifecycleMu.Lock()
	if !s.started {
		s.stopped = true
		s.lifecycleMu.Unlock()
		return
	}
	if !s.stopped {
		s.stopped = true
		s.cancel()
	}
	done := s.done
	s.lifecycleMu.Unlock()
	<-done
}

// newTicker returns nil when the current interval is disabled.
func (s *Sweep) newTicker() *time.Ticker {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.interval <= 0 || s.account == nil {
		return nil
	}
	return time.NewTicker(s.interval)
}

// tick resolves a nil ticker (disabled) to a channel that never fires.
func (s *Sweep) tick(ticker *time.Ticker) <-chan time.Time {
	if ticker == nil {
		return nil
	}
	return ticker.C
}

func (s *Sweep) runOnce(parent context.Context) {
	s.mu.RLock()
	account := s.account
	s.mu.RUnlock()
	if account == nil {
		return
	}
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	defer cancel()
	// FinanceOverview refreshes the cache and fires balance-low alerts on
	// channels below one unit.
	if _, err := account.FinanceOverview(ctx); err != nil {
		log.Printf("alert: sweep finance: %v", err)
	}
	// ProbeAll re-checks every enabled channel's access token; 401/403 probes
	// fire token-expired alerts.
	if _, err := account.ProbeAll(ctx); err != nil {
		log.Printf("alert: sweep probe: %v", err)
	}
}

// DailySummary is the scheduled digest (Metapi dailySummaryService-inspired):
// aggregates channel health, failures and low balances once a day.
type DailySummary struct {
	db          *store.DB
	notifier    *webhook.Notifier
	mu          sync.RWMutex
	interval    time.Duration
	updateCh    chan struct{}
	now         func() time.Time
	lifecycleMu sync.Mutex
	started     bool
	stopped     bool
	ctx         context.Context
	cancel      context.CancelFunc
	done        chan struct{}
}

// NewDailySummary creates the daily digest runner. interval <= 0 or
// enabled=false disables it.
func NewDailySummary(db *store.DB, notifier *webhook.Notifier, interval time.Duration, enabled bool) *DailySummary {
	if !enabled {
		interval = 0
	}
	return &DailySummary{
		db:       db,
		notifier: notifier,
		interval: interval,
		updateCh: make(chan struct{}, 1),
		now:      time.Now,
		done:     make(chan struct{}),
	}
}

// Start launches the digest loop (runs once immediately, then on the tick).
// The goroutine always runs so a later SetInterval can start an initially
// disabled digest without a restart.
func (s *DailySummary) Start() {
	s.lifecycleMu.Lock()
	if s.started || s.stopped {
		s.lifecycleMu.Unlock()
		return
	}
	s.started = true
	s.ctx, s.cancel = context.WithCancel(context.Background())
	ctx := s.ctx
	s.lifecycleMu.Unlock()
	go func() {
		defer close(s.done)
		s.mu.RLock()
		interval := s.interval
		s.mu.RUnlock()
		// Preserve the original semantics: an initially disabled digest does
		// not run once at startup (a later SetInterval only schedules the
		// next run). A restart inside the interval no longer re-sends it —
		// the last sent time is persisted as a job_runs row.
		if interval > 0 && s.dueIn(interval) == 0 {
			s.runOnce(ctx)
		}
		var timer *time.Timer
		var timerC <-chan time.Time
		disarm := func() {
			if timer != nil {
				timer.Stop()
				timer = nil
			}
			timerC = nil
		}
		arm := func() {
			disarm()
			s.mu.RLock()
			interval := s.interval
			s.mu.RUnlock()
			if interval <= 0 || s.db == nil || s.notifier == nil {
				return
			}
			// A never-sent digest (or one whose interval elapsed while the
			// process was down) is due right away; otherwise wait the
			// remaining time. In production the interval only arrives through
			// RuntimeConfig.SetAlert after startup (env is 0), so this is the
			// path that actually arms the first real digest.
			timer = time.NewTimer(s.dueIn(interval))
			timerC = timer.C
		}
		arm()
		defer disarm()
		for {
			select {
			case <-s.updateCh:
				arm()
			case <-timerC:
				s.runOnce(ctx)
				arm()
			case <-ctx.Done():
				return
			}
		}
	}()
}

// SetInterval hot-reloads the digest cadence (<= 0 pauses the loop).
func (s *DailySummary) SetInterval(interval time.Duration) {
	s.mu.Lock()
	s.interval = interval
	s.mu.Unlock()
	select {
	case s.updateCh <- struct{}{}:
	default:
	}
}

// Stop halts the digest loop. Idempotent: a second call is a no-op.
func (s *DailySummary) Stop() {
	s.lifecycleMu.Lock()
	if !s.started {
		s.stopped = true
		s.lifecycleMu.Unlock()
		return
	}
	if !s.stopped {
		s.stopped = true
		s.cancel()
	}
	done := s.done
	s.lifecycleMu.Unlock()
	<-done
}

const (
	dailySummaryJobName = "daily_summary"
	// dailySummaryRetry delays a retry when a digest attempt failed to
	// deliver (webhook/Telegram outage), so a transient outage does not cost
	// a full day of digests.
	dailySummaryRetry = 15 * time.Minute
)

// jobRunDelivered reports whether a recorded daily_summary job run actually
// delivered the digest. Legacy rows without a payload are treated as sent.
func jobRunDelivered(summary string) bool {
	if strings.TrimSpace(summary) == "" {
		return true
	}
	var payload struct {
		Sent *bool `json:"sent"`
	}
	if err := json.Unmarshal([]byte(summary), &payload); err != nil {
		return true
	}
	if payload.Sent == nil {
		return true
	}
	return *payload.Sent
}

// silentAgeLabel renders how long a job has been quiet in the unit that reads
// naturally at that scale, e.g. "51 小时" or "4 天".
func silentAgeLabel(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	hours := int(d.Hours())
	if hours >= 48 {
		return fmt.Sprintf("%d 天", hours/24)
	}
	return fmt.Sprintf("%d 小时", hours)
}

// balanceLine names the cheapest channels from the latest balance snapshots,
// e.g. "余额最低: 灵境 0.4万 · 伏枥 12.0万". Empty when no snapshot exists — the
// caller then omits the line instead of printing a pointer to empty pages.
func balanceLine(db *store.DB) string {
	points, err := db.LatestBalanceByChannel(7)
	if err != nil {
		log.Printf("alert: daily summary balance snapshots: %v", err)
		return ""
	}
	const maxShown = 3
	parts := make([]string, 0, maxShown)
	for _, p := range points {
		if len(parts) == maxShown {
			break
		}
		name, truncated := textclip.Runes(strings.TrimSpace(p.ChannelName), 16)
		if name == "" {
			name = fmt.Sprintf("#%d", p.ChannelID)
		}
		if truncated {
			name += "…"
		}
		parts = append(parts, fmt.Sprintf("%s %.1f万", name, float64(p.Balance)/10000))
	}
	if len(parts) == 0 {
		return ""
	}
	return "余额最低: " + strings.Join(parts, " · ")
}

// jobFailureParts renders the failed-job ranking for the digest, e.g.
// "backup ×2 · db_gc ×1". Timestamps stay out of the line on purpose: the digest
// is a 24h rollup and the console's job history holds the exact rows.
func jobFailureParts(failed []store.FailedJob) []string {
	parts := make([]string, 0, len(failed))
	for _, f := range failed {
		name := strings.TrimSpace(f.Job)
		if name == "" {
			name = "未命名任务"
		}
		parts = append(parts, fmt.Sprintf("%s ×%d", name, f.Count))
	}
	return parts
}

// alertFailureParts ranks the undelivered alerts by rule, e.g.
// "渠道可用性过低 ×2 · 渠道探测失败 ×1". Rows arrive newest first, so the order
// follows the most recent failures rather than the alphabet.
func alertFailureParts(alerts []store.UndeliveredAlert) []string {
	order := make([]string, 0, len(alerts))
	seen := make(map[string]bool, len(alerts))
	counts := make(map[string]int, len(alerts))
	for _, a := range alerts {
		name := strings.TrimSpace(a.RuleName)
		if name == "" {
			name = "未命名规则"
		}
		counts[name]++
		if !seen[name] {
			seen[name] = true
			order = append(order, name)
		}
	}
	if len(order) > 4 {
		order = order[:4]
	}
	parts := make([]string, 0, len(order))
	for _, name := range order {
		parts = append(parts, fmt.Sprintf("%s ×%d", name, counts[name]))
	}
	return parts
}

// lastOutcome returns timestamps of the most recent digest attempt and the
// most recent successful delivery, read back from the job_runs rows recorded
// by runOnce. Without this a restart (deploy, crash) reset the ticker and
// re-sent the "daily" digest immediately; and a failed delivery used to count
// as "last sent", suppressing the digest for a full interval.
func (s *DailySummary) lastOutcome() (lastAttempt, lastSent time.Time) {
	s.mu.RLock()
	db := s.db
	s.mu.RUnlock()
	if db == nil {
		return time.Time{}, time.Time{}
	}
	runs, err := db.RecentJobRunsFiltered(store.JobRunFilter{Job: dailySummaryJobName, Limit: 20})
	if err != nil || len(runs) == 0 {
		return time.Time{}, time.Time{}
	}
	for _, run := range runs {
		t, err := time.Parse("2006-01-02 15:04:05", run.StartedAt)
		if err != nil {
			continue
		}
		t = t.UTC()
		if lastAttempt.IsZero() || t.After(lastAttempt) {
			lastAttempt = t
		}
		if jobRunDelivered(run.Summary) && (lastSent.IsZero() || t.After(lastSent)) {
			lastSent = t
		}
	}
	return lastAttempt, lastSent
}

// dueIn returns how long until the next digest should go out (0 = due now).
func (s *DailySummary) dueIn(interval time.Duration) time.Duration {
	if interval <= 0 {
		return 0
	}
	s.mu.RLock()
	notifier := s.notifier
	s.mu.RUnlock()
	if notifier != nil && !notifier.HasChannel() {
		// Nothing to deliver to: do not spin on an undeliverable digest; the
		// config watcher re-arms the loop as soon as a channel is added.
		return interval
	}
	lastAttempt, lastSent := s.lastOutcome()
	now := s.now()
	if lastSent.IsZero() {
		if lastAttempt.IsZero() {
			return 0
		}
		if d := lastAttempt.Add(dailySummaryRetry).Sub(now); d > 0 {
			return d
		}
		return 0
	}
	next := lastSent.Add(interval)
	if lastAttempt.After(lastSent) {
		// The latest attempt failed to deliver: retry after the short backoff
		// instead of waiting out a whole interval.
		next = lastAttempt.Add(dailySummaryRetry)
	}
	if d := next.Sub(now); d > 0 {
		return d
	}
	return 0
}

func (s *DailySummary) runOnce(ctx context.Context) {
	s.mu.RLock()
	db := s.db
	s.mu.RUnlock()
	if db == nil {
		return
	}
	s.mu.RLock()
	notifier := s.notifier
	s.mu.RUnlock()
	if notifier == nil {
		return
	}
	if !notifier.HasChannel() {
		// No delivery channel configured: skip the run without recording an
		// attempt, so the digest fires as soon as a channel is configured and
		// does not pile up failed job_runs.
		return
	}
	started := s.now()
	overviews, err := db.Channel.ListOverviews(s.now())
	if err != nil {
		log.Printf("alert: daily summary channel list: %v", err)
		return
	}
	total := len(overviews)
	var healthy, degraded, unhealthy, disabled, unknown, autoDisabled int
	var failures int64
	for _, o := range overviews {
		failures += int64(o.FailureCount)
		switch o.HealthState {
		case domain.HealthStateHealthy:
			healthy++
		case domain.HealthStateDegraded:
			degraded++
		case domain.HealthStateUnhealthy:
			unhealthy++
		case domain.HealthStateDisabled:
			disabled++
		case domain.HealthStateUnknown:
			unknown++
		}
		if o.Channel.Status == domain.StatusAutoDisabled {
			autoDisabled++
		}
	}
	var lines []string
	lines = append(lines, fmt.Sprintf("渠道总数: %d", total))
	// The five health states partition the channel list, so these counts add up to
	// 渠道总数. Two things used to break that arithmetic. Never-probed channels
	// (HealthStateUnknown) were counted nowhere, so a fresh install showed a
	// breakdown that quietly totalled less than the line above. And auto-disabled
	// channels were printed as a fifth sibling category even though
	// DeriveHealthState already reports them as unhealthy — the same channel
	// appeared twice and the numbers could add up to more than the total, which
	// left the reader unsure whether there was another disabled channel to go and
	// fix. Annotate the unhealthy bucket instead, and name 未探测 only when it
	// is non-zero: a permanently-zero category is exactly the kind of filler that
	// teaches people to skim the digest.
	unhealthyCell := fmt.Sprintf("不健康: %d", unhealthy)
	if autoDisabled > 0 {
		unhealthyCell = fmt.Sprintf("不健康: %d（其中自动禁用 %d）", unhealthy, autoDisabled)
	}
	parts := []string{
		fmt.Sprintf("健康: %d", healthy),
		fmt.Sprintf("降级: %d", degraded),
		unhealthyCell,
		fmt.Sprintf("已禁用: %d", disabled),
	}
	if unknown > 0 {
		parts = append(parts, fmt.Sprintf("未探测: %d", unknown))
	}
	lines = append(lines, strings.Join(parts, " · "))
	lines = append(lines, fmt.Sprintf("累计失败成员: %d", failures))
	// Balances come from the finance sweep, which can only query a site that has
	// a user credential stored. An api-key-only install therefore never records a
	// snapshot, and the old fixed "低余额: 见各连接详情页" line pointed every reader
	// at pages that were never populated — one permanently empty line per day,
	// which is exactly what teaches people to skim the digest. Name the cheapest
	// channels when snapshots exist, and stay quiet when they don't.
	if line := balanceLine(db); line != "" {
		lines = append(lines, line)
	}

	// Usage digest: the health counts above say whether channels still answer;
	// this block says what the day actually cost. Prompt-cache hit rate is
	// worth surfacing because cached input bills far cheaper — a channel that
	// silently stops reporting cache reads shows up as a cost jump long before
	// it shows up as a failure.
	since := s.now().Add(-24 * time.Hour)
	usage, usageErr := db.Usage.SummarySince(store.UsageScope{}, &since)
	if usageErr != nil {
		log.Printf("alert: daily summary usage: %v", usageErr)
	}
	// usage_records only holds billable (2xx, metered) requests, so its status
	// breakdown always reads 0 failures. Request and failure counts come from
	// proxy_logs instead — the same source as the request_fail_rate alert — so
	// the digest matches the console.
	reqCount, failCount := db.ProxyLog.FailRate(since)
	if reqCount == 0 && usageErr == nil {
		reqCount = int(usage.RequestCount)
	}
	// The headline must print whenever there was any activity, even on a day
	// where every request failed: an all-failure day is exactly the one the
	// operator most needs to see "失败 N", yet usage_records would be empty
	// there and the old code dropped the line entirely.
	if reqCount > 0 || failCount > 0 {
		lines = append(lines, fmt.Sprintf("近24小时请求: %d（失败 %d）", reqCount, failCount))
	}
	if usageErr == nil && usage.RequestCount > 0 {
		lines = append(lines, fmt.Sprintf("Token: prompt %d · completion %d · 合计 %d",
			usage.PromptTokens, usage.CompletionTokens, usage.TotalTokens))
		if usage.PromptTokens > 0 {
			rate := float64(usage.CacheReadTokens) / float64(usage.PromptTokens)
			if rate > 1 {
				rate = 1
			}
			lines = append(lines, fmt.Sprintf("提示缓存命中: %.1f%%（读取 %d tokens）", rate*100, usage.CacheReadTokens))
		}
		lines = append(lines, fmt.Sprintf("估算花费: $%.4f", usage.Cost))
		if usage.AvgLatencyMs > 0 {
			lines = append(lines, fmt.Sprintf("成功请求平均耗时: %.1fs", float64(usage.AvgLatencyMs)/1000))
		}
	}

	// Failure attribution: the health counters above and the request totals say
	// how bad the day was, but not where to look. The request_fail_rate alert
	// already attaches TopFailBriefs/TopFailingChannels to its detail lines; the
	// digest is the one place an operator reads every day, so it needs the same
	// attribution — otherwise "失败 390" is a number with no owner. Both queries
	// reuse the console's counting rules, so the digest can never disagree with
	// the logs page. failCount is already computed above from FailRate; reuse it
	// so the headline and the attribution can never drift.
	if failCount > 0 {
		if briefs, err := db.ProxyLog.TopFailBriefs(since, 3); err != nil {
			log.Printf("alert: daily summary fail briefs: %v", err)
		} else if len(briefs) > 0 {
			parts := make([]string, 0, len(briefs))
			for _, b := range briefs {
				parts = append(parts, fmt.Sprintf("%s ×%d", b.Brief, b.Count))
			}
			lines = append(lines, "近24小时失败原因 Top3: "+strings.Join(parts, " · "))
		}
		if chans, err := db.ProxyLog.TopFailingChannels(since, 3); err != nil {
			log.Printf("alert: daily summary failing channels: %v", err)
		} else if len(chans) > 0 {
			parts := make([]string, 0, len(chans))
			for _, c := range chans {
				name := c.ChannelName
				if name == "" {
					name = "未命名"
				}
				parts = append(parts, fmt.Sprintf("%s#%d ×%d", name, c.ChannelID, c.Failed))
			}
			lines = append(lines, "失败最多渠道 Top3: "+strings.Join(parts, " · "))
		}
	}
	// Failover visibility: the FailRate number above only counts surviving rows,
	// so channels that fail every attempt read as "0 failures" whenever another
	// channel rescues the request. Production proved the gap is wide — over seven
	// days 352 cross-channel attempts were absorbed versus 71 final failures, and
	// a single 24h window absorbed 118 against a "失败 2" headline. Without this
	// line the digest reports a perfectly healthy day while a channel degrades
	// underneath it, and the first real symptom is the model dying once that
	// channel is the only option. Deliberately outside the failCount block: the
	// absorbed case is exactly the one where failCount is near zero.
	if absorbed, err := db.ProxyLog.FailoverAbsorbed(since); err != nil {
		log.Printf("alert: daily summary failover absorbed: %v", err)
	} else if absorbed > 0 {
		line := fmt.Sprintf("近24小时故障转移吸收 %d 次上游错误", absorbed)
		if srcs, err := db.ProxyLog.TopFailoverSources(since, 3); err != nil {
			log.Printf("alert: daily summary failover sources: %v", err)
		} else if len(srcs) > 0 {
			parts := make([]string, 0, len(srcs))
			for _, c := range srcs {
				name := c.ChannelName
				if name == "" {
					name = "未命名"
				}
				parts = append(parts, fmt.Sprintf("%s#%d ×%d", name, c.ChannelID, c.Failed))
			}
			line += "（来自 " + strings.Join(parts, " · ") + "）"
		}
		lines = append(lines, line)
	}
	// Job health: everything above describes what the gateway did for clients.
	// This line describes whether the gateway's own scheduled work (backup,
	// db_gc, discovery_refresh, alert sweep) is still running. A failed job has
	// no other voice — no alert rule watches job_runs, and the console's job
	// history is a tab nobody opens daily. Omitted on a clean day (a "0 次失败"
	// line every day is noise), but the successful count still prints so an
	// operator can tell "nothing failed" apart from "nothing ran at all".
	// health_sweep is excluded: it marks a run failed whenever most probed
	// channels are down, which is a channel alert (already the 不健康 line above)
	// rather than a defect in the gateway's own scheduled work. Counting it here
	// would contradict the health line in the same message.
	if health, err := db.JobRunHealth(since, 3, "health_sweep"); err != nil {
		log.Printf("alert: daily summary job health: %v", err)
	} else if health.Failed > 0 {
		line := fmt.Sprintf("近24小时任务失败 %d 次", health.Failed)
		if parts := jobFailureParts(health.TopFailed); len(parts) > 0 {
			line += "：" + strings.Join(parts, " · ")
		}
		lines = append(lines, line)
	} else if health.OK > 0 {
		lines = append(lines, fmt.Sprintf("近24小时任务: %d 次全部成功", health.OK))
	}
	// The line above only counts the jobs that did run. A job that stops being
	// scheduled writes no row at all, so "全部成功" stays true while — say — the
	// backup has not run for three days, and nothing in the digest contradicts
	// it. Absence is the only trace, so ask for it explicitly. 36h is safe: over
	// 30 days the largest real gap in production was 24h (daily_summary) and
	// everything else stayed under 10.8h, and a daily job that misses a night is
	// exactly what this should catch. The lookback matches the default job_runs
	// retention (14 days); past that the evidence is pruned and the silence
	// becomes unknowable, so do not extend it past the retention setting.
	if silent, err := db.SilentJobs(s.now(), 14*24*time.Hour, 36*time.Hour, 5); err != nil {
		log.Printf("alert: daily summary silent jobs: %v", err)
	} else if len(silent) > 0 {
		parts := make([]string, 0, len(silent))
		for _, sj := range silent {
			name, truncated := textclip.Runes(sj.Job, 32)
			if truncated {
				name += "…"
			}
			parts = append(parts, fmt.Sprintf("%s 已 %s未运行", name, silentAgeLabel(s.now().Sub(sj.LastRunAt))))
		}
		lines = append(lines, "任务静默: "+strings.Join(parts, " · "))
	}
	// Alert delivery: the digest arriving at 03:00 proves the notifier worked at
	// 03:00, but a channel that fails only part of the day (Telegram 429/5xx, a
	// timeout, a proxy restart) drops those alerts with no trace beyond
	// alert_events.delivered=0 — a field only the console's alert list shows. A
	// partial outage of the alerting path is exactly the failure you must not
	// learn about from a missed alert, so name it here. Clean days stay silent:
	// the digest that just arrived is the positive signal.
	if dh, err := db.AlertDeliveryHealthSince(since, 20); err != nil {
		log.Printf("alert: daily summary alert delivery: %v", err)
	} else if dh.Undelivered > 0 {
		line := fmt.Sprintf("近24小时告警投递失败 %d 条", dh.Undelivered)
		if parts := alertFailureParts(dh.Recent); len(parts) > 0 {
			line += "：" + strings.Join(parts, " · ")
		}
		if len(dh.Recent) > 0 {
			reason := strings.TrimSpace(dh.Recent[0].DeliveryError)
			if reason != "" {
				clipped, truncated := textclip.Runes(reason, 60)
				if truncated {
					clipped += "…"
				}
				line += "，最近失败原因：" + clipped
			}
		}
		lines = append(lines, line)
	}
	sent := notifier.SendAlert(ctx, webhook.AlertInfo, "每日摘要", strings.Join(lines, "\n"))
	var runErr error
	if !sent {
		runErr = errors.New("digest delivery failed: no alert channel accepted it")
	}
	if err := db.RecordJobRun(dailySummaryJobName, started, s.now().Sub(started), runErr, map[string]any{"sent": sent}); err != nil {
		log.Printf("alert: daily summary job record: %v", err)
	}
}
