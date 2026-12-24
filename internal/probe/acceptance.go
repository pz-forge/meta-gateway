package probe

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/lan/meta-gateway/internal/callplan"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/store"
)

// New-member long-output acceptance.
//
// A tiny "hi" probe proves a member answers, but not that its answer is whole:
// some relays (new-api behind a low max_output_tokens ceiling) return HTTP 200
// with finish_reason=length after a few hundred tokens no matter what the
// client asked for. The gateway used to learn that only from live traffic —
// the user's conversation was cut mid-sentence first. This sweep asks every
// newly added route member for a genuinely long reply, once, and persists both
// the verdict (member_output_acceptance) and the observed ceiling, so routing
// can steer around the truncated channel before the next user hits it.
const (
	// AcceptanceMaxTokens is the output budget the acceptance call asks for.
	// Large enough to expose the caps seen in the wild (hundreds to ~2k), small
	// enough to stay cheap: one call per newly added member, once.
	AcceptanceMaxTokens = 2048
	// AcceptanceTimeout bounds one acceptance call; long-form generation plus
	// reasoning models can take minutes, so it is far above the tiny probe.
	AcceptanceTimeout = 4 * time.Minute
	// AcceptanceInterval is how often the background sweep looks for new
	// members without a verdict.
	AcceptanceInterval = 30 * time.Second
	// AcceptanceBatch caps how many members one sweep checks.
	AcceptanceBatch = 2
	// acceptanceBodyLimit caps how much response JSON we read.
	acceptanceBodyLimit = 8 << 20
	// acceptanceCapMargin: a length-stopped reply at >= 90% of the requested
	// budget just means the model used the room it was given; below that it
	// was silently capped.
	acceptanceCapMargin = 0.9
	// AcceptanceMaxAttempts is how many transient failures (429, 5xx, network)
	// a member may collect before its verdict settles as a permanent failure.
	// A budget is needed: without one a genuinely dead upstream would be
	// retried forever and keep occupying sweep slots.
	AcceptanceMaxAttempts = 5
	// AcceptanceRetryBase and AcceptanceRetryCap bound the exponential backoff
	// between retries: 2m, 6m, 18m, 54m (capped at 1h). A 429 that clears
	// after a rate-limit window is picked up again within minutes instead of
	// being forgotten for good.
	AcceptanceRetryBase = 2 * time.Minute
	AcceptanceRetryCap  = time.Hour
	// AcceptanceRecheckInterval is how long an exhausted member is left alone
	// before the sweep gives it one more try. Spending the retry budget must
	// stop the sweep from hammering a broken upstream, but it must not bury the
	// member for good: the whole budget is over in ~2h20m (2m+6m+18m+54m+1h),
	// while relays regularly answer 500 "Model service temporarily
	// unavailable" for a whole afternoon (prod: members 927/928 on channel 32).
	// Once the cooldown passes the member re-enters the pending set with a
	// fresh attempt budget.
	AcceptanceRecheckInterval = 12 * time.Hour
)

// acceptancePrompt asks for unambiguous long-form output. A short prompt
// question would let a capped upstream stop naturally with finish_reason=stop
// and mask the ceiling.
const acceptancePrompt = "请写一篇约 1500 字的中文说明文，主题是「城市里的树」。要求分 6 个自然段，每段 200 字以上，不要使用列表或小标题，直接输出正文。"

// AcceptanceService checks newly added route members once with a long-output
// request and persists the verdict.
type AcceptanceService struct {
	db      *store.DB
	relay   Relay
	logger  *slog.Logger
	running sync.Mutex
}

func NewAcceptanceService(db *store.DB, relay Relay, logger *slog.Logger) *AcceptanceService {
	if logger == nil {
		logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &AcceptanceService{db: db, relay: relay, logger: logger}
}

// Run sweeps for pending members until ctx is cancelled.
func (s *AcceptanceService) Run(ctx context.Context) {
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		started := time.Now()
		s.RunPending(ctx, AcceptanceBatch)
		delay := AcceptanceInterval
		if elapsed := time.Since(started); elapsed >= delay {
			delay = time.Second
		}
		timer.Reset(delay)
	}
}

// RunPending checks up to limit pending members sequentially and returns how
// many verdicts were recorded. Safe to call from tests or an admin action.
func (s *AcceptanceService) RunPending(ctx context.Context, limit int) int {
	s.running.Lock()
	defer s.running.Unlock()
	pending, err := s.db.OutputAcceptance.Pending(limit)
	if err != nil {
		s.logger.Warn("acceptance: list pending members", "error", err)
		return 0
	}
	checked := 0
	for _, p := range pending {
		if ctx.Err() != nil {
			break
		}
		if s.checkOne(ctx, p) {
			checked++
		}
	}
	return checked
}

// acceptanceUnverifiable reports whether a failed call tells us nothing about
// the member's output ceiling. A pinned row that is cooling down, switched off
// or has no usable credential never reaches the upstream, and a sweep that is
// shutting down (context.Canceled) asked for nothing either; those calls are
// skipped so the next sweep retries.
//
// A call that ran into AcceptanceTimeout is different: the upstream was asked
// and answered nothing for four minutes. Skipping that left the member in the
// pending set with no attempt counted and no deadline, and because Pending
// takes the lowest member ids every 30s a hung relay was picked again right
// away (Run retries after 1s once a sweep overran) and burned a four-minute
// slot on every pass forever, starving the members behind it. It is treated as
// a transient failure now: counted, backed off, and after the budget parked on
// the 12h recheck.
func acceptanceUnverifiable(err error) bool {
	if err == nil {
		return false
	}
	var pin *proxy.PinFailure
	if errors.As(err, &pin) {
		return true
	}
	return errors.Is(err, context.Canceled)
}

// acceptanceRetryableStatus reports whether an upstream HTTP status is
// transient. 429 (rate limited or quota refreshed later), 408/409/425
// (concurrency and request races, common on shared relay pools) and every 5xx
// say nothing about the channel's output ceiling, so pinning a permanent
// failed verdict on them is wrong.
func acceptanceRetryableStatus(code int) bool {
	switch code {
	case 408, 409, 425, 429:
		return true
	}
	return code >= 500 && code <= 599
}

// acceptanceRetryDelay is the backoff after the given number of failed attempts
// (1-based): base, base*3, base*9, ... capped at AcceptanceRetryCap.
func acceptanceRetryDelay(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	d := AcceptanceRetryBase
	for i := 1; i < attempts; i++ {
		d *= 3
		if d >= AcceptanceRetryCap {
			return AcceptanceRetryCap
		}
	}
	if d > AcceptanceRetryCap {
		return AcceptanceRetryCap
	}
	return d
}

// acceptanceSignals is what a response body tells us about truncation.
type acceptanceSignals struct {
	limit      bool
	completion int
}

// acceptanceVerdict decides whether the reply was silently truncated. A reply
// that stopped for any reason other than a token ceiling — or that used
// (almost) the whole requested budget — passes; a length-stopped reply that
// spent clearly less than the budget exposes the upstream's hidden ceiling.
func acceptanceVerdict(sig acceptanceSignals, requested int) (ok bool, capTokens int, detail string) {
	if !sig.limit {
		return true, 0, fmt.Sprintf("finish_reason=stop, completion_tokens=%d", sig.completion)
	}
	if sig.completion <= 0 {
		return false, 0, "finish_reason=length without usage; cannot size the ceiling"
	}
	if float64(sig.completion) >= float64(requested)*acceptanceCapMargin {
		return true, 0, fmt.Sprintf("finish_reason=length at %d/%d tokens (budget spent)", sig.completion, requested)
	}
	return false, sig.completion, fmt.Sprintf(
		"silent output cap: finish_reason=length at %d tokens although %d were requested",
		sig.completion, requested)
}

// readAcceptanceSignals scans a non-streaming response JSON for the stop
// reason and the highest completion/output token count, covering OpenAI
// (finish_reason/completion_tokens), Anthropic (stop_reason/output_tokens),
// Gemini (finishReason) and Responses (reason/max_output_tokens) shapes.
func readAcceptanceSignals(body []byte) acceptanceSignals {
	var sig acceptanceSignals
	var root any
	if err := json.Unmarshal(body, &root); err != nil {
		return sig
	}
	var walk func(any)
	walk = func(v any) {
		switch t := v.(type) {
		case map[string]any:
			for k, val := range t {
				switch k {
				case "finish_reason", "stop_reason", "finishReason", "reason":
					if str, ok := val.(string); ok && isLengthStopReason(str) {
						sig.limit = true
					}
				case "completion_tokens", "output_tokens", "candidatesTokenCount":
					if f, ok := val.(float64); ok && int(f) > sig.completion {
						sig.completion = int(f)
					}
				}
				walk(val)
			}
		case []any:
			for _, e := range t {
				walk(e)
			}
		}
	}
	walk(root)
	return sig
}

func isLengthStopReason(reason string) bool {
	switch strings.ToLower(strings.TrimSpace(reason)) {
	case "length", "max_tokens", "max_output_tokens", "model_length":
		return true
	}
	return false
}

// checkOne runs the long-output request against one pinned member and writes
// its verdict. It reports whether a verdict was stored (a member that could not
// be run at all stays pending without a verdict).
func (s *AcceptanceService) checkOne(ctx context.Context, p store.PendingAcceptanceMember) bool {
	// A wildcard route has no single concrete model to send; asking an upstream
	// for the literal pattern ("gpt-4*") only earns a 4xx and a permanent failed
	// verdict for a healthy member. Pending already filters these out.
	if strings.ContainsAny(p.Model, "*?") {
		s.logger.Info("acceptance: skipping wildcard route", "route", p.RouteID, "member", p.MemberID, "model", p.Model)
		return false
	}
	rec := &store.MemberOutputAcceptance{
		MemberID:  p.MemberID,
		ChannelID: p.ChannelID,
		RouteID:   p.RouteID,
		Model:     p.Model,
	}
	fail := func(detail string) bool {
		rec.OK = false
		rec.Attempts = p.Attempts
		rec.NextRetryAt = ""
		rec.Detail = clipDetail(detail)
		if err := s.db.OutputAcceptance.Record(rec); err != nil {
			s.logger.Warn("acceptance: record verdict", "member", p.MemberID, "error", err)
		}
		s.logger.Info("acceptance: member failed", "member", p.MemberID, "channel", rec.ChannelID,
			"model", p.Model, "detail", rec.Detail)
		return true
	}
	// retry handles a transient failure. While the attempt budget lasts it
	// records the attempt plus a backoff deadline, so the member re-enters
	// Pending when the deadline passes instead of being pinned as permanently
	// failed by one 429 or one 500. Once the budget is spent the failure
	// settles, so a genuinely broken upstream stops consuming sweep slots.
	retry := func(detail string) bool {
		attempts := p.Attempts + 1
		rec.OK = false
		rec.Attempts = attempts
		if attempts >= AcceptanceMaxAttempts {
			// Budget spent: back off hard instead of burying the member for
			// good. The verdict stays failed (routing still steers around it),
			// but a recheck deadline puts it back in the pending set later so
			// an outage that outlasts the ~2h20m retry window does not turn
			// into a permanent exclusion.
			rec.Attempts = 0
			rec.NextRetryAt = time.Now().UTC().Add(AcceptanceRecheckInterval).Format(time.RFC3339)
			rec.Detail = clipDetail(fmt.Sprintf("%s (gave up after %d attempts, re-check in %s)",
				detail, attempts, AcceptanceRecheckInterval))
			if err := s.db.OutputAcceptance.Record(rec); err != nil {
				s.logger.Warn("acceptance: record verdict", "member", p.MemberID, "error", err)
			}
			s.logger.Info("acceptance: member failed after transient retries", "member", p.MemberID,
				"channel", rec.ChannelID, "model", p.Model, "attempts", attempts,
				"recheck_in", AcceptanceRecheckInterval.String(), "detail", rec.Detail)
			return true
		}
		delay := acceptanceRetryDelay(attempts)
		rec.NextRetryAt = time.Now().UTC().Add(delay).Format(time.RFC3339)
		rec.Detail = clipDetail(fmt.Sprintf("%s (transient, retry %d/%d in %s)",
			detail, attempts, AcceptanceMaxAttempts, delay))
		if err := s.db.OutputAcceptance.Record(rec); err != nil {
			s.logger.Warn("acceptance: record retry", "member", p.MemberID, "error", err)
		}
		s.logger.Info("acceptance: transient failure, will retry", "member", p.MemberID,
			"channel", rec.ChannelID, "model", p.Model, "attempts", attempts,
			"retry_in", delay.String(), "detail", clipDetail(detail))
		return true
	}

	policy, err := s.db.Channel.CallPolicyFor(p.ChannelID)
	if err != nil {
		s.logger.Warn("acceptance: resolve call policy, using the real form", "channel", p.ChannelID, "error", err)
		policy = domain.CallPolicyRealCallsOnly
	}
	plan, err := callplan.Request(policy, domain.PurposeProbe, callplan.Spec{
		Model:     p.Model,
		Prompt:    acceptancePrompt,
		MaxTokens: AcceptanceMaxTokens,
		ChannelID: p.ChannelID,
	}, acceptancePrompt)
	if err != nil {
		return fail("build request: " + err.Error())
	}

	callCtx, cancel := context.WithTimeout(ctx, AcceptanceTimeout)
	defer cancel()
	started := time.Now()
	res, meta := s.relay.ChatCompletionsWithMeta(callCtx, proxy.Request{
		RequestID:       fmt.Sprintf("accept-%d-%d", p.MemberID, time.Now().Unix()),
		Model:           p.Model,
		Body:            plan.Body,
		Stream:          false,
		PreferChannelID: p.ChannelID,
		PreferMemberID:  p.MemberID,
		// Keeps acceptance traffic out of health/proxy-log bookkeeping and
		// bypasses the learned-cap gate it is meant to feed.
		Probe: true,
	})
	elapsed := time.Since(started)
	if meta != nil {
		if meta.ChannelID > 0 {
			rec.ChannelID = meta.ChannelID
		}
		rec.UpstreamModel = meta.UpstreamModel
	}
	if res == nil {
		return retry("empty result from proxy")
	}
	var body []byte
	if res.Body != nil {
		body, _ = io.ReadAll(io.LimitReader(res.Body, acceptanceBodyLimit))
		_ = res.Body.Close()
	}
	if res.Err != nil {
		if acceptanceUnverifiable(res.Err) {
			var pin *proxy.PinFailure
			code := ""
			if errors.As(res.Err, &pin) {
				code = pin.Code
			}
			s.logger.Info("acceptance: member not runnable, keeping it pending",
				"member", p.MemberID, "channel", p.ChannelID, "model", p.Model, "code", code, "error", res.Err)
			return false
		}
		// A hang is reported in our words: "context deadline exceeded" alone
		// does not tell an operator which timeout ran out.
		if errors.Is(res.Err, context.DeadlineExceeded) {
			return retry(fmt.Sprintf("upstream timed out after %s", AcceptanceTimeout))
		}
		return retry("upstream error: " + res.Err.Error())
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		detail := fmt.Sprintf("upstream status %d: %s", res.StatusCode, string(body))
		if acceptanceRetryableStatus(res.StatusCode) {
			return retry(detail)
		}
		return fail(detail)
	}

	sig := readAcceptanceSignals(body)
	ok, capTokens, detail := acceptanceVerdict(sig, AcceptanceMaxTokens)
	rec.OK = ok
	rec.CompletionTokens = sig.completion
	rec.CapTokens = capTokens
	rec.Detail = clipDetail(detail)
	// A settled verdict (pass, silent cap, or empty reply) clears any pending
	// retry and keeps the attempt count for auditability.
	rec.Attempts = p.Attempts
	rec.NextRetryAt = ""
	if err := s.db.OutputAcceptance.Record(rec); err != nil {
		s.logger.Warn("acceptance: record verdict", "member", p.MemberID, "error", err)
	}
	if capTokens > 0 {
		upstream := rec.UpstreamModel
		if upstream == "" {
			upstream = p.Model
		}
		if err := s.db.ChannelOutputCap.Record(rec.ChannelID, upstream, capTokens, "probe"); err != nil {
			s.logger.Warn("acceptance: record output cap", "channel", rec.ChannelID, "model", upstream, "error", err)
		}
	}
	s.logger.Info("acceptance: member checked",
		"member", p.MemberID, "channel", rec.ChannelID, "model", p.Model,
		"upstream_model", rec.UpstreamModel, "ok", ok, "completion_tokens", sig.completion,
		"cap_tokens", capTokens, "elapsed_ms", elapsed.Milliseconds())
	return true
}

func clipDetail(detail string) string {
	detail = strings.TrimSpace(detail)
	if len(detail) > 300 {
		return detail[:300]
	}
	return detail
}
