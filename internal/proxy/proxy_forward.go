// Package proxy orchestrates routing, retries, upstream relay, and attempt logs.
package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/outbound"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/routing"
	"github.com/lan/meta-gateway/internal/store"
)

// replayReadCloser replays a prefix consumed for stream validation while
// preserving the upstream body's Close semantics.
type replayReadCloser struct {
	io.ReadCloser
	prefix *bytes.Reader
}

func (r *replayReadCloser) Read(p []byte) (int, error) {
	if r.prefix != nil && r.prefix.Len() > 0 {
		return r.prefix.Read(p)
	}
	return r.ReadCloser.Read(p)
}

func readResponseBody(body io.Reader, limit int64) ([]byte, error) {
	if limit <= 0 {
		limit = preserveBodyReadLimit
	}
	data, err := io.ReadAll(io.LimitReader(body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%w: exceeds %d bytes", ErrResponseTooLarge, limit)
	}
	return data, nil
}

// cancelBoundBody keeps a per-attempt timeout context alive for a streaming
// response and cancels it exactly when the client closes the stream.
type cancelBoundBody struct {
	io.ReadCloser
	once     sync.Once
	cancel   context.CancelFunc
	closeErr error
}

type idleTimeoutBody struct {
	io.ReadCloser
	timeout  time.Duration
	once     sync.Once
	closeErr error
	// buf is the owned read buffer, grown once and reused for every chunk.
	// Streams are a hot path: allocating a fresh copy per Read turned a 40-chunk
	// answer into 40 short-lived buffers of the read size. It is dropped on a
	// timeout, because the abandoned reader goroutine may still be writing into
	// it and must not scribble over the next chunk.
	buf []byte
}

func (b *idleTimeoutBody) Read(p []byte) (int, error) {
	type readResult struct {
		n   int
		err error
	}
	// Read into the owned buffer. If the timeout wins, the underlying Read may
	// still be unwinding after Close; letting that goroutine write into the
	// caller's buffer would race with the caller reusing it for the next read.
	// The buffer is reused between reads instead of reallocated, and abandoned
	// (b.buf = nil) whenever a read is lost to the timeout.
	if cap(b.buf) < len(p) {
		b.buf = make([]byte, len(p))
	}
	buffer := b.buf[:len(p)]
	result := make(chan readResult, 1)
	go func() {
		n, err := b.ReadCloser.Read(buffer)
		result <- readResult{n: n, err: err}
	}()
	timer := time.NewTimer(b.timeout)
	defer timer.Stop()
	select {
	case outcome := <-result:
		if outcome.n > 0 {
			copy(p, buffer[:outcome.n])
		}
		return outcome.n, outcome.err
	case <-timer.C:
		// The goroutine above may still write into buffer after it unwinds.
		b.buf = nil
		_ = b.Close()
		return 0, fmt.Errorf("proxy: upstream stream idle for %s", b.timeout)
	}
}

func (b *idleTimeoutBody) Close() error {
	b.once.Do(func() { b.closeErr = b.ReadCloser.Close() })
	return b.closeErr
}

func (b *cancelBoundBody) Close() error {
	b.once.Do(func() {
		b.closeErr = b.ReadCloser.Close()
		if b.cancel != nil {
			b.cancel()
		}
	})
	return b.closeErr
}

func (s *Service) ChatCompletions(ctx context.Context, req Request) *relay.Result {
	result, _ := s.ForwardWithMeta(ctx, req)
	return result
}

// ChatCompletionsWithMeta is the same as ChatCompletions but also reports which upstream was used.
func (s *Service) ChatCompletionsWithMeta(ctx context.Context, req Request) (*relay.Result, *AttemptMeta) {
	return s.ForwardWithMeta(ctx, req)
}

// ForwardWithMeta selects a channel, resolves credentials, and forwards to the OpenAI-compatible path.
func (s *Service) ForwardWithMeta(ctx context.Context, req Request) (finalResult *relay.Result, finalMeta *AttemptMeta) {
	// Parameters the adaptive fixup below removed from the outgoing body. Kept in
	// the function scope so the first attempt that rewrites the body also tells
	// every later attempt's client response: requestBody is mutated once and every
	// subsequent attempt on any channel sends the rewritten body, so a failover
	// does not undo the adaptation.
	var adaptedActions []string
	// Named results plus one defer carry the plugin decision trail out of every
	// return path — including the early error returns that have no attempt meta
	// of their own. Without it the trail would die here: req is a value copy, so
	// the caller's Request never sees the decisions taken on its behalf.
	defer func() {
		if finalResult != nil && finalMeta != nil {
			finalMeta.AttemptLogID = finalResult.AttemptLogID
			// A fallback replay returns the inner attempt's meta with its own
			// ResolvedModel; keep it instead of overwriting it with the model
			// this call was asked for.
			if finalMeta.FallbackFrom == "" {
				finalMeta.ResolvedModel = req.Model
			}
		}
		if len(req.HookDecisions) == 0 {
			return
		}
		// Same for the decision trail: the fallback replay already appended
		// its decisions to a superset of this slice.
		if finalMeta != nil && len(finalMeta.HookDecisions) >= len(req.HookDecisions) {
			return
		}
		if finalMeta == nil {
			finalMeta = &AttemptMeta{}
		}
		finalMeta.HookDecisions = req.HookDecisions
	}()
	// Report any parameter the gateway had to drop or clamp, on every return path:
	// the client otherwise cannot tell why its response_format/tool_choice did not
	// take effect.
	defer func() {
		if len(adaptedActions) == 0 || finalResult == nil || finalResult.Header == nil {
			return
		}
		finalResult.Header.Set(AdaptedParamsEchoHeader, joinEchoList(adaptedActions))
	}()
	if rejected := normalizeAndAuthorize(&req); rejected != nil {
		return rejected, nil
	}
	// walkStarted anchors the client-visible elapsed time recorded as total_ms:
	// a failover request's final attempt only sees its own latency, so each
	// AttemptMeta carries how long the client had already waited before that
	// attempt (PriorElapsedMs). A fallback replay inherits the time its earlier
	// walk already spent through req.priorElapsedMs.
	walkStarted := s.now()
	if req.priorElapsedMs > 0 {
		walkStarted = walkStarted.Add(-time.Duration(req.priorElapsedMs) * time.Millisecond)
	}
	// Failover state for one relay request: channels retired entirely
	// (channel-wide failure), individual alias variants retired (the upstream
	// name failed while its channel siblings may be healthy), and the two-layer
	// fallback preference — stay on the last failing channel to exhaust its
	// variants before moving to another channel. constraint is passed into every
	// round's selector call and mutated as attempts fail.
	excludedChannels := make(map[int64]struct{})
	excludedMembers := make(map[int64]struct{})
	constraint := &routing.SelectionConstraint{
		ExcludedMembers: excludedMembers,
		RouteGroup:      req.RouteGroup,
		TeamAccess:      req.TeamAccess,
		// The admin 试调 and a health probe name one upstream. Telling the
		// selector about that pin keeps a single-mode route from reporting its
		// non-pinned rows as ineligible — the pin is the more specific choice,
		// and pickPreferred below needs the row to still be selectable.
		PinnedMemberID: req.PreferMemberID, RecoveryProbe: req.Probe,
		PinnedChannelID: req.PreferChannelID,
	}
	// Resolve the sticky session key: an explicit client header wins;
	// otherwise derive a content digest from the request body (stateless
	// clients get affinity through their conversation content).
	sessionKey := routing.SessionKeyFromRequest(req.Body, req.SessionKey)
	if req.TeamAccess != nil && sessionKey != "" {
		sessionKey = fmt.Sprintf("team:%d:key:%d:%s", req.TeamAccess.UserID, req.DownstreamKeyID, sessionKey)
	}
	req.SessionKey = sessionKey
	stickyStore := s.sticky.Load()
	var last *relay.Result
	var lastMeta *AttemptMeta
	// Last request-shaped 4xx seen during the walk (400/413/415/422). Its body
	// is the one response that tells the caller how to fix the request, so it
	// wins over a trailing 5xx/transport failure instead of being buried by the
	// last candidate's generic error (production case: a malformed body got 400
	// from a dozen channels, then the last candidate answered 503 so the client
	// was told "no available channel").
	type clientErrorSnapshot struct {
		attemptLogID int64
		status       int
		header       http.Header
		latencyMs    int
		body         []byte
	}
	var clientErr *clientErrorSnapshot
	var clientErrMeta *AttemptMeta
	// Request-shaped 4xx consensus: an invalid request body is rejected the
	// same way by every upstream it reaches. Track which distinct channels
	// answered the identical request-shaped 4xx so the exhausted walk can stop
	// instead of replaying the same rejected body through every remaining
	// channel (production: one "field messages is required" request walked 12
	// channels / 15 attempts over ~16s before returning the same 400).
	shapedRejections := make(map[string]map[int64]struct{})
	shapedStop := false
	// finishAfterWalk picks the response once the walk has no more candidates
	// to try: a request-shaped 4xx outweighs a trailing 5xx/transport failure,
	// and its attempt row is promoted so the console, delivery bookkeeping and
	// the client all agree on which attempt produced the returned status.
	finishAfterWalk := func(last *relay.Result, lastMeta *AttemptMeta) (*relay.Result, *AttemptMeta) {
		if clientErr == nil || last == nil || (last.Err == nil && last.StatusCode < http.StatusInternalServerError) {
			return last, lastMeta
		}
		if err := s.db.ProxyLog.PromoteAttempt(req.RequestID, clientErr.attemptLogID); err != nil {
			log.Printf("proxy: promote attempt request=%s log=%d: %v", req.RequestID, clientErr.attemptLogID, err)
		}
		if last.Body != nil {
			_ = last.Body.Close()
		}
		res := &relay.Result{
			AttemptLogID: clientErr.attemptLogID,
			StatusCode:   clientErr.status,
			Header:       clientErr.header.Clone(),
			LatencyMs:    clientErr.latencyMs,
		}
		if clientErr.body != nil {
			res.Body = io.NopCloser(bytes.NewReader(clientErr.body))
		}
		return res, clientErrMeta
	}
	// responsesRefusal records why the Responses→chat fallback could not be
	// built. It is only used at the very end: when every channel answered 404 to
	// a native /v1/responses, the client needs this reason instead of the
	// upstream's "404 page not found".
	var responsesRefusal error
	retrySafe := retrySafeRequest(req)
	// The opt-in escape hatch for image mutations: images are the one family
	// the retry matrix never re-opens (an idempotency header cannot de-duplicate
	// a generation across keys or channels), so an operator who accepts that risk
	// can turn the walk back on. It is still not a blank cheque — the per-answer
	// gate below re-checks every failure and only continues when the upstream
	// provably rejected the request before generating anything.
	imagesReplayOnReject := !retrySafe && !pinnedUpstream(req) && s.imagesFailoverEnabled.Load() && imageMutation(req)
	imagesReplayAmbiguous := imagesReplayOnReject && s.imagesFailoverIncludeAmbiguous.Load()
	imagesReplayUncertain := imagesReplayOnReject && s.imagesFailoverIncludeUncertain.Load()
	// Route-level retry overrides tune the round counts (retry_times /
	// channel_retry_times) but cannot re-enable cross-channel failover when
	// the process default is off, bypass an admin channel pin, or skip the
	// non-idempotent-write safety gate.
	allowCrossChannelRetries := s.crossChannelFailoverEnabled.Load() && !pinnedUpstream(req) && (retrySafe || imagesReplayOnReject)
	if req.TeamAccess != nil && req.TeamAccess.DisableFailover {
		allowCrossChannelRetries = false
	}
	maxAttempts := int(s.retryTimes.Load())
	if !allowCrossChannelRetries {
		maxAttempts = 0
	}
	cooldown := time.Duration(s.cooldownNs.Load())
	if !retrySafe && !imagesReplayOnReject {
		// A lost response after a successful generation/charge must not be
		// replayed against another key or channel unless the caller supplied an
		// idempotency key that the upstream can honor.
		maxAttempts = 0
	}
	maxAttempts = req.TeamAccess.LimitRetries(maxAttempts)
	// Exhausted candidate walk (v4.41.0, opt-in, off by default): instead of
	// stopping after retry_times rounds, keep walking the remaining candidates —
	// sibling real models on the same site first, then the other sites — until
	// one succeeds, the pool is empty, the client leaves, or the optional
	// wall-clock budget runs out. Retry-safe only: non-idempotent writes, images
	// and pinned/probe traffic (and DisableFailover teams) never get here, and
	// with the switch off the retry_times contract is unchanged.
	exhaustFailover := retrySafe && allowCrossChannelRetries && s.exhaustChannelFailoverEnabled.Load()
	// The budget is a soft cap checked between candidates: an attempt already
	// in flight is allowed to finish instead of being aborted mid-answer.
	var exhaustDeadline time.Time
	if exhaustFailover {
		if budget := time.Duration(s.failoverBudgetNs.Load()); budget > 0 {
			exhaustDeadline = s.now().Add(budget)
		}
	}
	// Per-request bookkeeping for the exhausted walk. exhaustTried dedups the
	// same (channel, real upstream model) reached through two route members, and
	// exhaustChannelCounted keeps the channel-level failure tally that feeds
	// auto-disable at +1 per channel per request, so one bad request walking
	// many variants on the same site cannot count as five failures.
	exhaustTried := make(map[string]struct{})
	exhaustChannelCounted := make(map[int64]bool)
	const exhaustMaxAttempts = 500
	// Evaluate prompt guards once per request. Re-running them for every
	// channel retry caused repeated DB reads and could apply masking/exclusion
	// differently after the first attempt.
	promptGuardRules, guardExclude, guardReject := s.globalPromptGuards(&req)
	if guardReject != nil {
		return guardReject, nil
	}
	for _, id := range guardExclude {
		excludedChannels[id] = struct{}{}
	}
	// Request-content channel filters (exclude_request_types /
	// exclude_request_rules / max_request_body_bytes) are evaluated once per
	// request, before any selection: a channel that cannot serve this request
	// leaves the candidate pool entirely instead of costing an attempt.
	for id := range s.requestContentExcludes(&req) {
		excludedChannels[id] = struct{}{}
	}
	// Prompt-size estimate for the context-window guard below; 0 for non-JSON
	// bodies, which disables the guard.
	estimatedPromptTokens := EstimatePromptTokens(req.Body)
	// Modalities this request carries (image/audio/video/file), reused by the
	// capability gate for every candidate below.
	requestTypes := RequestTypes(req.Body)
	// Cost routing (routing_mode=cost) needs the request shape to turn per-1k
	// prices into a comparable cost; every other mode ignores these.
	constraint.PromptTokens = estimatedPromptTokens
	constraint.OutputTokens = requestMaxOutputTokens(req.Body)
	// Local skips (context-window, payload filters) do not consume an attempt,
	// so the route hook is guarded by a flag rather than by attempt == 0.
	routeHookRan := false
	// Route-level retry overrides: the first selection decision carries the
	// model's policy (nil = follow the global setting). The override can tune
	// the retry count only after the global failover and request-safety gates
	// have allowed cross-channel retries.
	var retryOverride *int
	var channelRetryOverride *int
	for attempt := 0; ; attempt++ {
		if exhaustFailover {
			// Hard safety ceiling: no route has this many members, so hitting it
			// means a selector bug, not a legitimate walk.
			if attempt >= exhaustMaxAttempts {
				break
			}
			if !exhaustDeadline.IsZero() && !s.now().Before(exhaustDeadline) {
				break
			}
		} else if attempt > maxAttempts {
			break
		}
		// refreshed tracks whether a 401 triggered a credential refresh for
		// this request; a successful replay is logged as refresh_retry.
		refreshed := false
		// streamErrorFrameFound/Message describe the final key attempt's
		// stream-open error frame (if any) so the post-key-loop cooldown
		// bookkeeping can read the embedded upstream status and retry hint.
		streamErrorFrameFound := false
		streamErrorFrameMessage := ""
		// attemptDeadlineFired records that the non-stream per-attempt timeout
		// (fwdCtx) expired — our own patience cap, after which failover stops.
		attemptDeadlineFired := false
		// monitorSkipped is set when an ignore_monitor error-passthrough rule
		// fired; the breaker/cooldown bookkeeping is skipped for that attempt.
		monitorSkipped := false
		// memberScopedFailure marks an outgoing failure as variant-specific: the
		// upstream answered for this real name while its channel siblings may
		// behave differently. The failover tail then retires only the member and
		// keeps the fallback walk on this channel instead of leaving it entirely.
		memberScopedFailure := false
		// rateLimitedChannel marks a 429 that names a rate-limit window in its
		// message ("1分钟内最多请求10次"): that throttle sits on the upstream
		// key/account every route member of the channel shares, not on this
		// one variant. The failover tail then leaves the channel for the rest
		// of the request instead of walking its siblings into the same 429.
		rateLimitedChannel := false
		// responsesPassthroughFallback state: whether the Responses→chat
		// fallback already ran for this attempt, and the category label attached
		// when the translated retry succeeds.
		responsesFallbackTried := false
		responsesFallbackCategory := ""
		// streamOnlyReplayed records that this attempt already answered a
		// non-streaming chat request with "stream is required" and replayed it as
		// a forced upstream stream on the same channel/member.
		streamOnlyReplayed := false
		// Plugin route hook: the one place a request may change WHICH model is
		// routed. Evaluated on the first round only — re-running it on a failover
		// round could silently move the client onto a different model than the
		// one already chosen for its request.
		if !routeHookRan {
			routeHookRan = true
			if interceptor := s.hookEnabled(); interceptor != nil {
				if rejected := s.applyRouteHook(ctx, &req, interceptor); rejected != nil {
					return rejected, nil
				}
			}
		}
		if !req.TeamAccess.AllowsModel(req.Model) {
			return &relay.Result{StatusCode: http.StatusForbidden, Err: errors.New("model not authorized")}, nil
		}
		decision, err := s.selector.SelectSticky(ctx, req.Model, excludedChannels, sessionKey, constraint)
		if err == nil {
			s.recordRoutingDecision(decision.RoutingMode)
		}
		if err == nil && !req.TeamAccess.AllowsMember(req.Model, decision.Selected.Member.ID) {
			return &relay.Result{StatusCode: http.StatusForbidden, Err: errors.New("route member not authorized")}, nil
		}
		// Persist a decision snapshot for audit: the full explanation
		// (candidates, scores, reasons, sticky/stable-first state) survives
		// even when the request later fails or the UI is long gone.
		s.insertDecisionSnapshot(req, decision, attempt+1)
		if err != nil {
			req.priorElapsedMs = int(s.now().Sub(walkStarted).Milliseconds())
			if res, meta, ok := s.tryModelFallbacks(ctx, &req, lastMeta); ok {
				if last != nil && last.Body != nil {
					_ = last.Body.Close()
				}
				return res, meta
			}
			if last != nil {
				return finishAfterWalk(last, lastMeta)
			}
			return &relay.Result{Err: err}, nil
		}
		if retryOverride == nil && decision.RetryTimesOverride != nil {
			retryOverride = decision.RetryTimesOverride
			if allowCrossChannelRetries {
				// Route rows are validated by the Admin API, but clamp here as a
				// last line of defence for old/corrupt rows and non-HTTP callers.
				maxAttempts = req.TeamAccess.LimitRetries(clampInt(*retryOverride, 0, 100))
			}
		}
		if channelRetryOverride == nil && decision.ChannelRetryTimesOverride != nil {
			channelRetryOverride = decision.ChannelRetryTimesOverride
		}
		candidate := decision.Selected
		req.RouteID = decision.RouteID
		if pinnedUpstream(req) {
			pinned, ok := pickPreferred(decision, req.PreferChannelID, req.PreferMemberID)
			if !ok {
				return &relay.Result{Err: pinFailure(decision, req)}, nil
			}
			candidate = pinned
		}
		modelGrayPool := decision.StableFirstOverride != nil && *decision.StableFirstOverride
		req.GrayAttempt = candidate.Channel.StableFirst && (decision.StableFirstHit || modelGrayPool)
		// Effective upstream name: members carrying {"real":"…"} rewrite the
		// client-facing alias into the channel's own name. Health bookkeeping
		// keyed on the request alias would conflate every variant sharing it —
		// blacklists below MUST use this real name instead.
		mappingJSON := strings.TrimSpace(decision.RouteMappingJSON)
		if memberMapping := strings.TrimSpace(candidate.Member.MappingJSON); memberMapping != "" {
			mappingJSON = memberMapping
		}
		effectiveModel := domain.ResolveUpstreamModel(req.Model, candidate.Member.MappingJSON, decision.RouteMappingJSON)
		// Same value the upstream sees; the log keeps it so an alias shared by
		// several real models stays attributable after the fact.
		req.UpstreamModel = effectiveModel
		// Per-(member, model) cooldown: when an upstream told us this model has
		// no available channel, park only that member for that model instead of
		// cooling the whole channel. Sibling models on the same member stay up.
		if !req.Probe && s.isModelCooling(candidate.Member.ID, effectiveModel) {
			excludedMembers[candidate.Member.ID] = struct{}{}
			constraint.PreferChannel = candidate.Channel.ID
			if last != nil && last.Body != nil {
				_ = last.Body.Close()
			}
			last = preserve(&relay.Result{StatusCode: http.StatusServiceUnavailable, Err: fmt.Errorf("model %s temporarily cooling on channel %d", effectiveModel, candidate.Channel.ID)})
			lastMeta = &AttemptMeta{
				ChannelID:     candidate.Channel.ID,
				ChannelName:   candidate.Channel.Name,
				MemberID:      candidate.Member.ID,
				Priority:      candidate.Member.Priority,
				Weight:        candidate.Member.Weight,
				UpstreamModel: effectiveModel,
			}
			attempt--
			continue
		}
		// Timeouts for this attempt: the channel's timeout_policy layered over
		// non_stream_timeout_seconds and the process defaults (per-model globs,
		// most specific match wins).
		timeouts := ResolveAttemptTimeouts(&candidate.Channel, effectiveModel, req.Model)
		if multiplier := int(s.reasoningFirstByteMultiplier.Load()); multiplier > 1 && isReasoningRequest(req.Body) {
			timeouts = RelaxFirstByteForReasoning(timeouts, multiplier)
		}
		// Context-window guard: a prompt that clearly does not fit the model's
		// declared window would only come back as an upstream 400. Skip that
		// member before an attempt is spent; the fallback walk then lands on a
		// channel with a larger window. Not counted as a retry.
		if !req.Probe && estimatedPromptTokens > 0 {
			if window := s.modelContextWindow(effectiveModel, req.Model); window > 0 && int64(estimatedPromptTokens) > window {
				excludedMembers[candidate.Member.ID] = struct{}{}
				constraint.PreferChannel = candidate.Channel.ID
				if last != nil && last.Body != nil {
					_ = last.Body.Close()
				}
				last = preserve(&relay.Result{StatusCode: http.StatusBadRequest, Err: fmt.Errorf("%w: estimated %d tokens (prompt + max output) exceed %s window %d on channel %d", ErrContextWindowExceeded, estimatedPromptTokens, effectiveModel, window, candidate.Channel.ID)})
				lastMeta = &AttemptMeta{
					ChannelID:     candidate.Channel.ID,
					ChannelName:   candidate.Channel.Name,
					MemberID:      candidate.Member.ID,
					Priority:      candidate.Member.Priority,
					Weight:        candidate.Member.Weight,
					UpstreamModel: effectiveModel,
				}
				log.Printf("proxy: channel=%d model=%s skipped: estimated %d tokens exceeds context window %d", candidate.Channel.ID, effectiveModel, estimatedPromptTokens, window)
				attempt--
				continue
			}
		}
		// Capability gate: if the operator annotated this model as unable to take
		// image/audio/video/file input, skip the member before spending an
		// attempt. Curated capability rows and recognised model families decide;
		// an unrecognised name is never gated.
		if !req.Probe && len(requestTypes) > 0 {
			if reasons := s.capabilityGateReasonsFor(effectiveModel, req.Model, requestTypes); len(reasons) > 0 {
				excludedMembers[candidate.Member.ID] = struct{}{}
				constraint.PreferChannel = candidate.Channel.ID
				if last != nil && last.Body != nil {
					_ = last.Body.Close()
				}
				last = preserve(&relay.Result{StatusCode: http.StatusBadRequest, Err: capabilityMismatch(effectiveModel, reasons)})
				lastMeta = &AttemptMeta{
					ChannelID:     candidate.Channel.ID,
					ChannelName:   candidate.Channel.Name,
					MemberID:      candidate.Member.ID,
					Priority:      candidate.Member.Priority,
					Weight:        candidate.Member.Weight,
					UpstreamModel: effectiveModel,
				}
				log.Printf("proxy: channel=%d model=%s skipped: does not accept %s input", candidate.Channel.ID, effectiveModel, strings.Join(reasons, ","))
				attempt--
				continue
			}
		}
		// Learned silent-output-cap gate: a member that previously clipped an
		// answer (finish_reason=length short of the client's budget) is kept in
		// channel_output_caps with the ceiling its upstream enforced. Skip it
		// when the client left output unbounded or asked for more than that
		// ceiling — but only if another candidate can take the request, so a
		// route whose every member is capped still serves instead of failing.
		if !req.Probe {
			if capTokens := s.learnedOutputCap(candidate.Channel.ID, effectiveModel); capTokens > 0 {
				maxOut := requestMaxOutputTokens(req.Body)
				if (maxOut <= 0 || maxOut > capTokens) && s.hasUncappedAlternative(decision, candidate.Member.ID, maxOut, excludedMembers) {
					excludedMembers[candidate.Member.ID] = struct{}{}
					constraint.PreferChannel = candidate.Channel.ID
					if last != nil && last.Body != nil {
						_ = last.Body.Close()
					}
					last = preserve(&relay.Result{StatusCode: http.StatusServiceUnavailable, Err: fmt.Errorf("model %s silently capped at %d output tokens on channel %d", effectiveModel, capTokens, candidate.Channel.ID)})
					lastMeta = &AttemptMeta{
						ChannelID:     candidate.Channel.ID,
						ChannelName:   candidate.Channel.Name,
						MemberID:      candidate.Member.ID,
						Priority:      candidate.Member.Priority,
						Weight:        candidate.Member.Weight,
						UpstreamModel: effectiveModel,
					}
					log.Printf("proxy: channel=%d model=%s skipped: learned output cap %d tokens (requested max output %d)", candidate.Channel.ID, effectiveModel, capTokens, maxOut)
					attempt--
					continue
				}
			}
		}
		// Channel-scoped rules are evaluated only once the candidate is known;
		// applying them before selection would incorrectly affect every channel.
		requestBody, guardReject, guardExcludeChannel := channelPromptGuards(promptGuardRules, candidate.Channel.ID, req.Model, req.Body)
		if guardReject != nil {
			return guardReject, nil
		}
		if guardExcludeChannel {
			excludedChannels[candidate.Channel.ID] = struct{}{}
			// A guard-excluded channel never sees a request: skipping it must not
			// consume the retry budget, or a few guarded channels can starve the
			// request of attempts and turn an available route into a 503.
			attempt--
			continue
		}
		// Model-not-found blacklist: skip a channel×real-name combination the
		// upstream permanently reported as unknown before spending an attempt.
		// Only the affected VARIANT retires — sibling names on the channel stay
		// eligible, and the fallback walk prefers their remaining ones.
		if blocked, err := s.db.IsModelBlocked(candidate.Channel.ID, effectiveModel); err == nil && blocked && !req.Probe {
			excludedMembers[candidate.Member.ID] = struct{}{}
			constraint.PreferChannel = candidate.Channel.ID
			if last != nil && last.Body != nil {
				_ = last.Body.Close()
			}
			last = preserve(&relay.Result{StatusCode: http.StatusServiceUnavailable, Err: fmt.Errorf("%w: model %s on channel %d", ErrModelBlacklisted, effectiveModel, candidate.Channel.ID)})
			lastMeta = &AttemptMeta{
				ChannelID:     candidate.Channel.ID,
				ChannelName:   candidate.Channel.Name,
				MemberID:      candidate.Member.ID,
				Priority:      candidate.Member.Priority,
				Weight:        candidate.Member.Weight,
				UpstreamModel: effectiveModel,
			}
			// The blocked variant was never contacted, so it must not eat a
			// retry attempt; otherwise every blocked variant on a route shrinks
			// the budget until healthy channels are never reached.
			attempt--
			continue
		}
		if exhaustFailover {
			// One send per (channel, real upstream model) per request: a route
			// can list the same variant twice or two members can map to the same
			// upstream name; the duplicate is not a new candidate.
			triedKey := fmt.Sprintf("%d\x00%s", candidate.Channel.ID, effectiveModel)
			if _, seen := exhaustTried[triedKey]; seen {
				excludedMembers[candidate.Member.ID] = struct{}{}
				constraint.PreferChannel = candidate.Channel.ID
				attempt--
				continue
			}
			exhaustTried[triedKey] = struct{}{}
		}
		// Burst guard: reserve one in-flight slot for the whole attempt sequence
		// on this channel (all keys + retries), so the selector sees real
		// occupancy while the request is in flight.
		s.acquireChannel(candidate.Channel.ID)
		released := false
		releaseAttempt := func() {
			if released {
				return
			}
			s.releaseChannel(candidate.Channel.ID)
			released = true
		}
		defer releaseAttempt()
		meta := &AttemptMeta{
			RouteID: decision.RouteID, RouteGroup: candidate.Member.GroupName,
			GrayAttempt:   req.GrayAttempt,
			ChannelID:     candidate.Channel.ID,
			ChannelName:   candidate.Channel.Name,
			MemberID:      candidate.Member.ID,
			Priority:      candidate.Member.Priority,
			Weight:        candidate.Member.Weight,
			UpstreamModel: effectiveModel,
			// Time already spent on earlier attempts of this request, so the
			// final log row's total_ms covers the whole client-visible wait
			// (e.g. a 125s 524 before the failover that answered) instead of
			// just this attempt.
			PriorElapsedMs: int(s.now().Sub(walkStarted).Milliseconds()),
		}
		billingRequest := req
		billingRequest.MemberID = candidate.Member.ID
		billingRequest.UpstreamModel = effectiveModel
		meta.BillingSnapshot = s.freezeBilling(billingRequest)
		if observer := s.liveTraceObserver.Load(); observer != nil && req.RequestID != "" {
			(*observer).Attempt(req.RequestID, attempt+1, candidate.Channel.Name, req.DownstreamProtocol, "")
		}
		gateHeld := false
		var gateGen uint64
		releaseGate := func() {
			if !gateHeld {
				return
			}
			s.gate.Release(candidate.Channel.ID, gateGen)
			gateHeld = false
		}
		defer releaseGate()
		// Hard per-channel concurrency ceiling: the slot is acquired ONCE per
		// channel attempt — outside the key/retry loops so a retryable failure
		// can never deadlock against the goroutine's own slot — and held until
		// the channel attempt ends (or, on success, handed to the response
		// body so concurrent streams are genuinely capped).
		maxConc := candidate.Channel.MaxConcurrent
		acquiredGen, gateErr := s.gate.Acquire(ctx, candidate.Channel.ID, maxConc)
		if gateErr != nil {
			return &relay.Result{Err: gateErr}, meta
		}
		gateGen = acquiredGen
		gateHeld = true
		var result *relay.Result
		var category string
		var retryable bool
		// Per-attempt preparation (adapter, protocol, stream policy, aliases,
		// rewrites, payload rules, endpoint, plugin request hook). A local
		// rejection comes back already recorded, so it is simply returned.
		plan, rejected := s.prepareAttempt(ctx, &req, candidate, effectiveModel, mappingJSON, requestBody, attempt+1)
		if rejected != nil {
			return rejected, meta
		}
		adapter, channelMap, effectivePath := plan.adapter, plan.channelMap, plan.effectivePath
		upstreamURL, requestBody, requestSource := plan.upstreamURL, plan.requestBody, plan.requestSource
		hookHeaders := plan.hookHeaders
		upstreamStream, aggregateUpstreamStream, synthesizeClientStream := plan.upstreamStream, plan.aggregateUpstreamStream, plan.synthesizeClientStream
		registryTranslation, responsesPassthroughFallback := plan.protocol.translation, plan.protocol.nativeFallback
		// Apply a learned output-token ceiling up front: once an upstream has
		// told us "max_tokens must be at most N", future requests to that model
		// are clamped before they are sent instead of paying a 400 + retry each
		// time. Only plain OpenAI-shaped bodies carry these top-level fields.
		openAIAdapter := adapter.Name() == "openai-compatible"
		if openAIAdapter {
			if limit := s.maxOutputTokensFor(effectiveModel); limit > 0 {
				if clamped, changed := applyMaxOutputTokenLimit(requestBody, limit); changed {
					requestBody = clamped
					log.Printf("proxy: clamped max output tokens to limit %d (request_id=%s channel=%d model=%s)", limit, req.RequestID, candidate.Channel.ID, effectiveModel)
				}
			}
		}
		// Aggregate all enabled site API keys; failover keys before leaving the channel.
		// Key-pool selection keys on the EFFECTIVE upstream name: a key's
		// recorded model set contains real names, so an alias/unified/renamed
		// request must resolve credentials against what the member maps to —
		// filtering on the public name starves the pool into a bogus
		// "credential unavailable".
		apiKeys, err := s.resolveAPIKeyPool(candidate.Channel, effectiveModel)
		if err != nil || len(apiKeys) == 0 {
			result = &relay.Result{Err: ErrCredential}
			category = "no_credential"
			retryable = true
			s.recordAttempt(req, candidate, attempt+1, result, category, "", 0)
			// Health bookkeeping keys on the name the upstream actually saw
			// (req.UpstreamModel), not the client-facing alias: an alias route
			// reaching "cn:x" and "global:x" must keep two records, or a fast
			// variant's failures would cool the slow one and vice versa.
			s.recordMemberFailure(req, candidate.Member.ID, candidate.Channel.ID, req.UpstreamModel, cooldown, category, true)

			excludedChannels[candidate.Channel.ID] = struct{}{}
			constraint.PreferChannel = 0
			last = preserve(result)
			lastMeta = meta
			releaseAttempt()
			releaseGate()
			continue
		}

		// stopWalk marks this channel attempt as one that must not be replayed: set
		// when an image failure cannot be proven to have happened before the
		// upstream generated anything. It is read twice — by the key loop (stop
		// walking keys) and by the failure tail (stop walking channels: a 4xx that
		// is not on the image whitelist would otherwise cool the member down and
		// move on).
		stopWalk := false

	restartKeyPool:
		// No key has been re-sent yet in this channel attempt: the same-key counter
		// restarts with the pool (and with a credential refresh, which jumps back
		// to this label).
		req.KeyRetries = 0
		// A non-idempotent write must never be replayed with another site key:
		// the first upstream may have accepted/charged it before the transport
		// error reached us. Re-apply this cap at the label because a successful
		// credential refresh replaces the pool before jumping back here. The
		// image opt-in lifts the cap here; the per-answer gate below keeps the
		// ambiguous failures single-shot.
		if !retrySafe && !imagesReplayOnReject && len(apiKeys) > 1 {
			apiKeys = apiKeys[:1]
		}
		for keyIndex, apiKey := range apiKeys {
			keyRetries := int(s.channelRetryTimes.Load())
			if channelRetryOverride != nil {
				keyRetries = clampInt(*channelRetryOverride, 0, 5)
			}
			// Images never re-send on the same key by default: the statuses that
			// reach this point are refusals (rate limit, overload, endpoint
			// mismatch), and none of them heal by hammering the same key again — a
			// re-send belongs on a different key or channel.
			//
			// The wider tiers are the exception. A 500/502 — or, in the blunt
			// tier, a timeout or a dead stream — is exactly the kind of failure a
			// plain re-send clears, and a single-channel deployment has no other
			// key or channel to walk to. Without this the tier would be a no-op
			// there. The budget is the same same-key budget ordinary requests get
			// (CHANNEL_RETRY_TIMES, or the route's override).
			if !retrySafe && !imagesReplayAmbiguous && !imagesReplayUncertain {
				keyRetries = 0
			}
			if exhaustFailover {
				// Exhausted walk: one send per (channel, real model, key). No
				// same-key re-send — the walk moves to the next candidate instead
				// of hammering a failing key. Other pooled keys are still walked
				// once each: they are different credentials, not a retry.
				keyRetries = 0
			}
			for keyAttempt := 0; ; keyAttempt++ {
				// What the log will say about this attempt: the first send on this key
				// is 0, the CHANNEL_RETRY_TIMES re-sends are 1, 2, … A 200 with a
				// non-zero value is a request the re-send budget rescued; a log full of
				// zeros means the budget only costs latency.
				req.KeyRetries = keyAttempt
				headers := adapter.AuthHeaders(apiKey.Secret)
				if headers.Get("Content-Type") == "" && strings.TrimSpace(req.ContentType) != "" {
					headers.Set("Content-Type", req.ContentType)
				}
				if overrideErr := mergeHeaderOverrides(headers, candidate.Channel.HeaderOverride); overrideErr != nil {
					result = &relay.Result{Err: fmt.Errorf("proxy: header override: %w", overrideErr)}
					category, retryable = classifyForChannel(result, domain.ParseRetryConfig(candidate.Channel.RetryConfig))
					break
				}
				if len(hookHeaders) > 0 {
					// Plugin headers ride next to the channel's own overrides; the
					// credential and transport framing stay the gateway's.
					mergePluginHeaders(headers, hookHeaders)
				}
				if idempotencyKey := requestHeader(req.Headers, "Idempotency-Key"); idempotencyKey != "" {
					headers.Set("Idempotency-Key", idempotencyKey)
				}
				// Time the upstream round trip for first-byte latency on streams.
				forwardStarted := s.now()
				// Non-streaming requests get an overall cap: an upstream that answers
				// headers and then stalls mid-body would otherwise pin this goroutine
				// until the client disconnects. Streaming requests are exempt — long
				// SSE sessions legitimately exceed any fixed budget, and their idle
				// detection is the stream path's responsibility. A channel-level
				// override serves slow upstreams (deep-reasoning models routinely
				// exceed the global five-minute budget).
				fwdCtx := ctx
				var attemptCancel context.CancelFunc
				// Only a true stream-to-stream passthrough is exempt. Whenever
				// EITHER side is non-streaming the exchange must complete before
				// the client can be answered, so it needs the overall budget:
				// force_stream aggregates a streaming upstream for a
				// non-streaming client, and that read is buffered whole with no
				// peek/idle guard of its own (those only wrap client streams).
				if !upstreamStream || !req.Stream {
					timeout := s.nonStreamTimeout
					if timeout <= 0 {
						timeout = nonStreamRequestTimeout
					}
					if seconds := candidate.Channel.NonStreamTimeoutSeconds; seconds > 0 {
						timeout = time.Duration(seconds) * time.Second
					}
					if timeouts.Total > 0 {
						timeout = timeouts.Total
					}
					fwdCtx, attemptCancel = context.WithTimeout(ctx, timeout)
				}
				// Per-channel outbound proxy: an override on the channel routes this
				// request through it (the transport's proxy hook reads the context).
				if proxyURL := strings.TrimSpace(candidate.Channel.ProxyURL); proxyURL != "" {
					fwdCtx = outbound.WithChannelProxy(fwdCtx, proxyURL)
				}
				// Responses passthrough fallback: an OpenAI-compatible channel that
				// lacks a native /v1/responses surface answers 404/405 (endpoint
				// missing). Replay ONCE with the request pivoted to chat/completions;
				// the pair's Response/Stream modes below convert the upstream
				// answer back to the Responses contract.
				//
				// A channel that already told us it has no native surface skips the
				// probe entirely: sending the body to an endpoint we know is missing
				// costs a full upload and a round-trip on every request, and the
				// answer is the same 404 the fallback exists to absorb.
				// (gate slot is held at the channel-attempt level, above the retry
				// loops — see the Acquire/releaseGate pair near the meta setup)
				nativeAttempted := true
				if responsesPassthroughFallback && s.nativeResponsesUnsupported(candidate.Channel.ID) {
					nativeAttempted = false
					result = &relay.Result{StatusCode: http.StatusNotFound}
				} else {
					result = s.relayForAttempt(req, timeouts).ForwardWithHeaders(fwdCtx, req.Method, upstreamURL, headers, requestBody)
				}
				if responsesPassthroughFallback && !responsesFallbackTried &&
					result != nil && result.Err == nil &&
					(result.StatusCode == http.StatusNotFound || result.StatusCode == http.StatusMethodNotAllowed) {
					if nativeAttempted {
						s.markNativeResponsesUnsupported(candidate.Channel.ID)
					}
					translated, droppedTools, translateErr := adapters.ResponsesToChatReport(requestSource)
					if translateErr != nil {
						// Stored conversation, background execution or a forced tool that
						// only a native upstream can run: this request needs a native
						// Responses upstream and the one we just tried does not have it.
						// Keep the upstream's 404 driving the failover walk, but remember
						// why so the client is not told "404 page not found" when nothing
						// else can serve it either.
						responsesRefusal = translateErr
						log.Printf("proxy: responses fallback refused (request_id=%s): %v", req.RequestID, translateErr)
					}
					if len(droppedTools) > 0 {
						// Server-side tools (web_search, mcp, ...) have no chat/completions
						// equivalent. The turn still runs; what was lost is named in the
						// response header and in the log, because "the model did not search
						// the web" has to be explainable afterwards.
						log.Printf("proxy: responses fallback dropped server-side tools (request_id=%s): %s", req.RequestID, strings.Join(droppedTools, ", "))
					}
					if prompt := strings.TrimSpace(candidate.Channel.SystemPrompt); prompt != "" && translateErr == nil {
						translated = injectSystemPrompt(translated, prompt)
					}
					chatURL, urlErr := s.resolveUpstreamURL(candidate.Channel, "chat/completions", adapter, effectiveModel)
					if translateErr == nil && urlErr == nil {
						fallbackTranslation, fallbackOK := s.registry.Translations.Lookup("responses", "openai")
						if fallbackOK && fallbackTranslation.Response != nil {
							if result.Body != nil {
								_ = result.Body.Close()
							}
							responsesFallbackTried = true
							registryTranslation = &fallbackTranslation
							responsesFallbackCategory = "responses_translated"
							// The pivoted replay is the endpoint that answers the client from
							// here on: log and echo THAT url, not the /responses one that 404'd.
							req.UpstreamURLActual = adapters.SafeURL(chatURL)
							result = s.relayForAttempt(req, timeouts).ForwardWithHeaders(fwdCtx, req.Method, chatURL, headers, translated)
							if result != nil && len(droppedTools) > 0 {
								if result.Header == nil {
									result.Header = http.Header{}
								}
								result.Header.Set(DroppedToolsEchoHeader, strings.Join(droppedTools, ","))
							}
						} else {
							log.Printf("proxy: responses fallback translation missing (request_id=%s)", req.RequestID)
						}
					}
				}
				// Adaptive request-parameter fixup: when an OpenAI-compatible
				// upstream answers 400/422 blaming an optional parameter or an
				// over-limit max_tokens, rewrite the body once and re-send on the
				// same key before falling through to failover. This is the
				// drop_params / max_tokens-clamp behaviour without requiring the
				// client to know each upstream's quirks.
				if openAIAdapter && result != nil && result.Err == nil &&
					(result.StatusCode == http.StatusBadRequest || result.StatusCode == http.StatusUnprocessableEntity) {
					errText := modelNotFoundText(result)
					if limit := maxOutputTokensFromError(errText); limit > 0 {
						s.learnMaxOutputTokens(effectiveModel, req.Model, limit)
					}
					if adaptedBody, actions := adaptRequestParams(requestBody, errText); len(actions) > 0 {
						if result.Body != nil {
							_ = result.Body.Close()
						}
						requestBody = adaptedBody
						adaptedActions = append(adaptedActions, actions...)
						log.Printf("proxy: adapted request params (request_id=%s channel=%d model=%s actions=%s)", req.RequestID, candidate.Channel.ID, effectiveModel, strings.Join(actions, ","))
						result = s.relayForAttempt(req, timeouts).ForwardWithHeaders(fwdCtx, req.Method, upstreamURL, headers, requestBody)
					}
				}
				// Stream-only upstream: the channel answered "stream is required"
				// for a non-streaming chat request. Every member of that channel
				// shares the policy, so walking its siblings only burns attempts
				// (production: {"code":11101,"msg":"Non-stream chat request is
				// currently not supported"} was retried on three members of the same
				// channel and ended as a 400 for the client). Replay this attempt
				// once as a forced upstream stream and let the aggregation path hand
				// the client the non-streaming body it asked for.
				if openAIAdapter && !req.Stream && !req.Probe && !streamOnlyReplayed &&
					effectivePath == "chat/completions" && !aggregateUpstreamStream &&
					result != nil && result.Err == nil &&
					(result.StatusCode == http.StatusBadRequest || result.StatusCode == http.StatusUnprocessableEntity) &&
					isStreamOnlyRejection(upstreamErrorText(result)) {
					streamOnlyReplayed = true
					s.markStreamOnlyChannel(candidate.Channel.ID)
					if result.Body != nil {
						_ = result.Body.Close()
					}
					upstreamStream = true
					aggregateUpstreamStream = true
					if streamBody, ok := forceStreamRequestBody(requestBody); ok {
						requestBody = streamBody
					}
					log.Printf("proxy: channel %d speaks streaming only (request_id=%s); replaying the non-streaming chat request as a forced stream", candidate.Channel.ID, req.RequestID)
					result = s.relayForAttempt(req, timeouts).ForwardWithHeaders(fwdCtx, req.Method, upstreamURL, headers, requestBody)
				}
				// Observed-only upstream rate-limit telemetry (x-ratelimit-*,
				// anthropic-ratelimit-*) is recorded regardless of outcome so the
				// console can show the last remaining quota/reset window.
				if result != nil {
					s.observeRateLimitHeaders(candidate.Channel.ID, effectiveModel, result.Header)
				}
				// Convert upstream 2xx bodies back to the client's contract: stream
				// policy, the translation pair's modes, adapter wrap, response map.
				result = convertSuccessBody(result, convertInput{
					adapter:                 adapter,
					channelMap:              channelMap,
					translation:             registryTranslation,
					effectivePath:           effectivePath,
					aggregateUpstreamStream: aggregateUpstreamStream,
					synthesizeClientStream:  synthesizeClientStream,
					clientStream:            req.Stream,
					customTools:             plan.customTools,
					onDuplicateReasoning: func() {
						log.Printf("proxy: duplicate reasoning content without tool calls request_id=%s channel_id=%d member_id=%d model=%s upstream_model=%s; truncated stream so the client retries", req.RequestID, candidate.Channel.ID, candidate.Member.ID, req.Model, effectiveModel)
						s.recordMemberFailure(req, candidate.Member.ID, candidate.Channel.ID, req.UpstreamModel, duplicateReasoningCooldown, "duplicate_reasoning", false)
					},
				})
				if errors.Is(result.Err, ErrDuplicateReasoning) {
					log.Printf("proxy: duplicate reasoning content without tool calls request_id=%s channel_id=%d member_id=%d model=%s upstream_model=%s; failing over to another candidate", req.RequestID, candidate.Channel.ID, candidate.Member.ID, req.Model, effectiveModel)
				}
				// Plugin response hook: a complete, non-streaming answer may be
				// rewritten before the client sees it. Streaming answers keep their
				// body as an open reader and are not offered (see HookResponse).
				if interceptor := s.hookEnabled(); interceptor != nil {
					result = s.applyResponseHook(ctx, &req, &candidate, effectiveModel, attempt+1, result, interceptor)
				}
				streamInterrupted := false
				streamErrorFrameFound = false
				streamErrorFrameMessage = ""
				var streamErrFrame streamErrorFrame
				if req.Stream && result.Err == nil && result.StatusCode >= 200 && result.StatusCode < 300 {
					peekStarted := time.Now()
					first, silent, peekErr := peekStreamStartWithTimeout(ctx, result.Body, timeouts.FirstByte)
					// The first-byte wait is spent inside this attempt. When the peek
					// fails the attempt really held the request for header latency plus
					// up to the whole first-byte budget, and the walk records no
					// total_ms on anything but the last attempt, so reporting only the
					// header latency leaves the timeline unreadable: production logged
					// an attempt as 11.9s that actually held the request for about 42s.
					peekWaitMs := int(time.Since(peekStarted).Milliseconds())
					if peekErr == nil && !silent {
						streamErrFrame, streamErrorFrameFound = firstFrameStreamError(first)
					}
					switch {
					case peekErr != nil:
						// Upstream answered 200 and then died before emitting any
						// data. The client has not received a byte yet, so this is a
						// normal retryable failure — fail over to the next key/channel.
						_ = result.Body.Close()
						result = &relay.Result{
							StatusCode: result.StatusCode,
							Header:     result.Header,
							LatencyMs:  result.LatencyMs + peekWaitMs,
							Err:        fmt.Errorf("proxy: stream closed before first byte: %w", peekErr),
						}
						streamInterrupted = true
					case silent:
						// A 200 stream that ended without delivering any content
						// frame ([DONE]/EOF after only role/usage frames) is a
						// silent failure — the client would receive an empty
						// response. Treat it like a first-byte death and fail over.
						_ = result.Body.Close()
						result = &relay.Result{
							StatusCode: result.StatusCode,
							Header:     result.Header,
							LatencyMs:  result.LatencyMs + peekWaitMs,
							Err:        fmt.Errorf("proxy: stream ended silently before any content: %w", ErrEmptyCompletion),
						}
						streamInterrupted = true
					case streamErrorFrameFound:
						// Upstream answered 200 and opened the stream with an error
						// frame before any content. The client has not received a byte
						// yet, so this candidate failed: close it and let the retry /
						// failover walk pick the next candidate instead of committing
						// the error frame to the client.
						_ = result.Body.Close()
						status := streamErrFrame.Status
						if status < 400 || status > 599 {
							status = http.StatusBadGateway
						}
						msg := streamErrFrame.Message
						if msg == "" {
							msg = "upstream stream error"
						}
						streamErrorFrameMessage = msg
						result = &relay.Result{
							StatusCode: status,
							Header:     result.Header,
							LatencyMs:  result.LatencyMs + peekWaitMs,
							Err:        fmt.Errorf("proxy: stream opened with an error frame: %s", msg),
						}
					default:
						// Replay the buffered prefix, then continue streaming the rest.
						result.Body = &replayReadCloser{
							ReadCloser: result.Body,
							prefix:     bytes.NewReader(first),
						}
						result.Body = &idleTimeoutBody{ReadCloser: result.Body, timeout: timeouts.Idle}
						// First-byte latency measured from relay start to the first
						// upstream byte (the peek above consumed it).
						result.FirstByteMs = int(s.now().Sub(forwardStarted).Milliseconds())
					}
				}
				// Plugin stream hook: the streaming half of the response point.
				// Every SSE event of the client-facing stream is offered on its
				// own; a non-streaming answer took the complete-body path above.
				if interceptor := s.hookEnabled(); interceptor != nil {
					result = s.applyEventHook(ctx, &req, &candidate, effectiveModel, attempt+1, result, interceptor)
				}
				if attemptCancel != nil {
					if result != nil && result.Err == nil && result.Body != nil {
						result.Body = &cancelBoundBody{ReadCloser: result.Body, cancel: attemptCancel}
					} else {
						// Capture the cap state before the cancel wipes fwdCtx.Err().
						if errors.Is(fwdCtx.Err(), context.DeadlineExceeded) {
							attemptDeadlineFired = true
						}
						attemptCancel()
					}
					attemptCancel = nil
				}
				category, retryable = classifyForChannel(result, domain.ParseRetryConfig(candidate.Channel.RetryConfig))
				// Remember a channel that only speaks streaming: retrying its other
				// members cannot help (the limit is channel-wide), so the next
				// attempt on it is planned as a forced upstream stream and
				// aggregated back to the non-streaming client.
				if category == "stream_only_channel" && !req.Stream && !req.Probe && req.OpenAIPath == "chat/completions" {
					s.markStreamOnlyChannel(candidate.Channel.ID)
				}
				// A successful Responses→chat fallback retry carries its own
				// category so logs show the protocol pivot instead of a plain 200.
				if responsesFallbackCategory != "" && result != nil && result.Err == nil &&
					result.StatusCode >= 200 && result.StatusCode < 300 {
					category = responsesFallbackCategory
				}
				// A transport-level timeout (outbound header/TLS timeout) surfaces
				// as context.DeadlineExceeded even though the client request
				// context is still alive and waiting. Reclassify it as a retryable
				// transport failure so the failover walk can try a faster channel;
				// only our own per-attempt cap (attemptDeadlineFired) or a dead
				// request context keeps the terminal "cancelled" semantics.
				if errors.Is(result.Err, context.DeadlineExceeded) && ctx.Err() == nil && !attemptDeadlineFired {
					category = "transport"
					retryable = true
				}
				localAdapterFailure := isLocalFailure(result.Err)
				// 401 refresh-retry: an expired session/access-token credential is
				// re-established through the check-in machinery exactly once per
				// request, then the request is replayed from the first key in the
				// refreshed pool. A successful replay is logged as refresh_retry.
				if retrySafe && !refreshed && !localAdapterFailure && result.Err == nil && result.StatusCode == http.StatusUnauthorized && s.credentialRefresher != nil {
					if s.refreshCredentialAndReplay(ctx, &candidate, &apiKeys, effectiveModel) {
						if result.Body != nil {
							_ = result.Body.Close()
							result.Body = nil
						}
						refreshed = true
						category = "refresh_retry"
						// Restart the range from the fresh, model-filtered pool without
						// consuming a channel retry budget.
						goto restartKeyPool
					}
				}
				if streamInterrupted && !localAdapterFailure {
					// The silent-empty variant keeps the finer empty_response
					// category; plain first-byte deaths read as interrupted.
					if !errors.Is(result.Err, ErrEmptyCompletion) {
						category = "stream_interrupted"
					}
					retryable = true
				}
				if streamErrorFrameFound && !localAdapterFailure {
					// A 200 stream that opened with an error frame before any
					// content is a clean candidate failure: retryable. The frame
					// can still wrap an upstream account-level error (new-api
					// relays ship quota_exceeded as "upstream HTTP 429: {...}" in
					// a 200 stream error frame). Treat that like the same error
					// delivered as a plain HTTP 4xx: account_error cools the
					// whole channel for the long accountErrorCooldown instead of
					// the short member-only cooldown, so the dead account stops
					// getting picked in the same and following requests.
					category = "stream_error_frame"
					retryable = true
					if isAccountLevelError(result.StatusCode, streamErrorFrameMessage) {
						category = "account_error"
					} else if isModelScopedUnavailable(result.StatusCode, streamErrorFrameMessage) {
						// "No available channel for model X under group Y" is
						// new-api reporting a missing model for this account;
						// a plain 4xx body with the same text is logged as
						// model_not_found by classifyErrorBriefText. Attribute
						// the frame the same way so the console shows the
						// not_found class and TopFailBriefs groups both
						// deliveries of the outage together. The cooldown path
						// below still keys off the same predicate.
						category = "model_not_found"
					}
				}
				// Image replay gate (opt-in only). Every failure is re-judged once
				// the answer is in, because the path-level gate above cannot know
				// whether the upstream had already generated (and billed) the image:
				//   rejected before working  → replay on the next key/channel
				//   504 / timeout / dead stream / empty 2xx → may already be generated
				// Under the blunt tier those become replayable too; otherwise they
				// stop the walk here.
				// The second case also clears retryable, which makes the tail below
				// return the answer instead of cooling the member down and walking
				// to the next candidate.
				if imagesReplayOnReject && !imageFailureMayReplay(result, imagesReplayAmbiguous, imagesReplayUncertain) {
					stopWalk = true
					retryable = false
				}
				// The channel consecutive-failure counter is incremented exactly once
				// per failed attempt (inside recordMemberFailure below); counting here
				// too would over-count a multi-key pool (3 keys + member = 4) and
				// trip auto-disable prematurely.
				if result.Err == nil && !retryable {
					break
				}
				if !retryable {
					// Local adapter/configuration errors do not heal by re-sending;
					// move to the next key (the channel-level branch decides failover).
					break
				}
				// A dead caller context ends the walk in every mode: re-sending a
				// picture nobody is waiting for only spends money.
				if ctx.Err() != nil {
					break
				}
				// A transport timeout under the blunt image tier is a "the upstream
				// took too long" answer, which is precisely what that tier is for.
				if !imagesReplayUncertain &&
					(errors.Is(result.Err, context.Canceled) || errors.Is(result.Err, context.DeadlineExceeded)) {
					break
				}
				// Retryable transport/business failures are re-sent on the same key
				// up to channelRetryTimes. Once exhausted, the key pool and then the
				// configured cross-channel retry rounds continue normally.
				//
				// The wider image tiers are the one request family that gets a
				// same-key budget while being a non-idempotent write. It is scoped
				// to 5xx in the warned tier on purpose — a refusal (429/503) still
				// walks on to another key instead of being hammered, because it
				// cannot heal in milliseconds. The blunt tier lifts the scoping,
				// since a timeout is exactly the failure a second try may clear.
				if !retrySafe && !imagesReplayUncertain && !(result.Err == nil && result.StatusCode >= 500) {
					break
				}
				// An account-level failure (quota/balance/link/suspension) will
				// not heal by re-sending to the same account: move straight on
				// to the next key/channel instead of burning the same-key budget.
				if category == "account_error" {
					break
				}
				// A model-scoped outage ("No available channel for model X
				// under group Y") is a property of this key's upstream group,
				// not a transient blip: re-sending to the same key cannot heal
				// it. Move on to the next key (another key on the channel may
				// sit in a group that does serve the model) or the next
				// candidate, and let the channel-level branch cool only this
				// (member, model) pair. This also covers the same rejection
				// wrapped in a 200 stream error frame.
				if result.Err == nil || streamErrorFrameFound {
					scopedText := modelNotFoundText(result)
					if streamErrorFrameFound {
						scopedText = streamErrorFrameMessage
					}
					if isModelScopedUnavailable(result.StatusCode, scopedText) {
						break
					}
				}
				if keyAttempt >= keyRetries {
					break
				}
				if result.Body != nil {
					_ = result.Body.Close()
				}
			}
			// Only the last key attempt for this channel is logged at the attempt counter
			// used for cross-channel retry; intermediate key fails stay on the same attempt.
			// A successful post-refresh replay keeps the refresh_retry attribution.
			if refreshed && result.Err == nil && result.StatusCode >= 200 && result.StatusCode < 300 {
				category = "refresh_retry"
			}
			if keyIndex == len(apiKeys)-1 || stopWalk || (result.Err == nil && !retryable) {
				s.recordAttempt(req, candidate, attempt+1, result, category, keyFingerprint(apiKey.Secret), apiKey.CredentialID)
			}
			if stopWalk || (result.Err == nil && !retryable) {
				break
			}
			if errors.Is(result.Err, context.Canceled) || errors.Is(result.Err, context.DeadlineExceeded) || ctx.Err() != nil {
				break
			}
			if result.Body != nil {
				_ = result.Body.Close()
			}
		}
		// Keep the soft in-flight count for every key and retry on this channel;
		// release only after the complete channel attempt has been exhausted.
		releaseAttempt()
		if result == nil {
			return &relay.Result{Err: ErrCredential}, meta
		}

		// Success is a 2xx upstream result. A 4xx client error is NOT success:
		// it falls through to the failover branch below so the next channel
		// gets a chance (channel capabilities are heterogeneous).
		if result.Err == nil && result.StatusCode >= 200 && result.StatusCode < 300 {
			if last != nil && last.Body != nil {
				_ = last.Body.Close()
			}
			// A probe success is the answer the operator asked for, not a health
			// signal: member cooldown reset, channel counter, error decay, and
			// latency sampling stay untouched so probe traffic never looks like
			// real traffic to the bookkeeping. The console's 试调 is the same
			// kind of call and is exempted the same way.
			// A duplicate-reasoning stream may already have tripped its guard
			// while the peek prefix was read (the whole upstream answer can
			// arrive in one burst). The guard recorded the member failure
			// already; do not let success bookkeeping clear that cooldown, and
			// do not bind a sticky session to the faulty channel.
			if !result.StreamAnomaly && !req.Probe && !req.Diagnostic {
				if err := s.db.RouteMember.RecordSuccess(candidate.Member.ID, s.now()); err != nil {
					log.Printf("proxy: record success member_id=%d: %v", candidate.Member.ID, err)
				}
				s.decayError(candidate.Channel.ID, req.UpstreamModel)
				s.recordMemberSuccess(candidate.Channel.ID)
				s.resetTransportFails(candidate.Member.ID)
				s.relaxSlowTransportStreak(candidate.Member.ID)
				s.relaxGatewayTimeoutStreak(candidate.Member.ID)
				s.resetAccountErrorFails(candidate.Channel.ID)
				if s.latencyAware.Load() && result.LatencyMs > 0 {
					s.observeLatency(candidate.Channel.ID, req.UpstreamModel, result.LatencyMs)
				}
			}
			// Bind the successful relay to its session key so the next request
			// of the same conversation prefers this channel (prompt-cache and
			// multi-turn continuity). Admin-pinned probes never bind, and a
			// route that opted out of affinity (routes.sticky_session=false,
			// or the global default off with no override) must not leave a
			// binding behind for when it opts back in.
			if stickyStore != nil && !result.StreamAnomaly && decision.StickyActive && sessionKey != "" && !pinnedUpstream(req) {
				// A success on the channel already bound at selection time just
				// extends the existing entry (and only if it is still live and
				// unchanged — a late success after expiry, eviction or a
				// concurrent failover rebind must not resurrect/overwrite it).
				// A miss or a success on another channel writes a fresh binding.
				if decision.StickyHit && decision.StickyChannelID != nil && *decision.StickyChannelID == candidate.Channel.ID {
					stickyStore.Refresh(sessionKey, candidate.Channel.ID, s.now())
				} else {
					stickyStore.Bind(sessionKey, candidate.Channel.ID, s.now())
				}
			}
			// Hand the gate slot to the response body: the hard ceiling now
			// covers the full stream lifetime (released when the handler closes
			// the body), not just the header phase. The relay handler always
			// closes the body it copies, so non-stream bodies release too.
			if gateHeld && result.Body != nil {
				body := result.Body
				// Direct release (not the guarded releaseGate): the guard is
				// for the defer/early-exit paths; ownership has moved to the
				// body wrapper, which fires exactly once via sync.Once.
				result.Body = &gateBoundBody{ReadCloser: body, release: func() { s.gate.Release(candidate.Channel.ID, gateGen) }}
				gateHeld = false
			}
			// A 2xx can still be silently clipped: some upstreams enforce an
			// output ceiling of their own and stop with finish_reason=length
			// while the client left output unbounded (or asked for more tokens
			// than were delivered). Watch the body the client receives and,
			// once it ends, cool the member that capped it and drop any sticky
			// binding to its channel so the next turn routes to a member that
			// returns the whole answer. Probes never trigger this bookkeeping.
			if result.Body != nil && !req.Probe && !req.Diagnostic {
				requested := requestMaxOutputTokens(req.Body)
				result.Body = newPrematureTruncationBody(result.Body, requested, func(completion int) {
					log.Printf("proxy: premature output truncation request_id=%s channel_id=%d member_id=%d model=%s upstream_model=%s completion_tokens=%d requested_max_tokens=%d; cooling member for %s", req.RequestID, candidate.Channel.ID, candidate.Member.ID, req.Model, effectiveModel, completion, requested, prematureTruncationCooldown)
					// Persist the ceiling this upstream enforced so later
					// requests skip the capped member instead of rediscovering
					// the clip every cooldown cycle.
					s.learnChannelOutputCap(candidate.Channel.ID, effectiveModel, completion, "relay")
					s.recordMemberFailure(req, candidate.Member.ID, candidate.Channel.ID, req.UpstreamModel, prematureTruncationCooldown, "premature_truncation", false)
					if stickyStore != nil && sessionKey != "" {
						stickyStore.Unbind(sessionKey, candidate.Channel.ID)
					}
				})
			}
			if req.UpstreamURLActual != "" {
				// Echo the endpoint that served the request. Without it a client
				// calling a custom path cannot tell which upstream answered once a
				// channel mapping or a per-request override relocated the call.
				if result.Header == nil {
					result.Header = make(http.Header)
				}
				result.Header.Set(UpstreamURLEchoHeader, req.UpstreamURLActual)
			}
			// Carry the prompt estimate along: if this 2xx comes back without a
			// usage block, the relay handler bills the estimate instead of zero.
			result.PromptEstimate = estimatedPromptTokens
			if !result.StreamAnomaly {
				s.releaseModelCooldown(candidate.Member.ID, effectiveModel)
			}
			return result, meta
		}
		// A dead request context (client gone, request deadline) or our own
		// per-attempt patience cap ends the walk. Transport-level timeouts with
		// a still-waiting client were reclassified above and keep failing over.
		if ctx.Err() != nil || errors.Is(result.Err, context.Canceled) {
			return result, meta
		}
		if attemptDeadlineFired {
			if !exhaustFailover {
				return result, meta
			}
			// Exhausted walk: our per-attempt patience cap fired while the client
			// is still waiting. That is this candidate's failure, not the end of
			// the walk — retire it and try the next one.
			retryable = true
			category = "transport"
		}
		// Configurable error passthrough rules (error_passthrough_rules)
		// override the default 4xx behavior for ALL 4xx responses — including
		// retryable ones (429 rate limits are the classic case). Rules are
		// read live on every request so edits apply instantly.
		//   passthrough     → return the upstream error, no failover/cooldown
		//   rewrite         → passthrough with a rewritten status code
		//   ignore_monitor  → keep failover, skip breaker/cooldown/counters
		if result.Err == nil && result.StatusCode >= 400 && result.StatusCode < 500 {
			errorText := modelNotFoundText(result)
			rule, mErr := s.db.ErrorRule.MatchErrorRule(result.StatusCode, errorText, req.Model, candidate.Channel.ID)
			if mErr == nil && rule != nil {
				switch rule.Action {
				case store.ErrorRulePassthrough, store.ErrorRuleRewrite:
					if rule.Action == store.ErrorRuleRewrite && rule.RewriteTo >= 100 && rule.RewriteTo <= 599 {
						result.StatusCode = rule.RewriteTo
					}
					category = "error_rule_" + rule.Action
					s.recordAttempt(req, candidate, attempt+1, result, category, "", 0)
					log.Printf("proxy: error rule %q passthrough status=%d model=%s channel=%d (request_id=%s)", rule.Name, result.StatusCode, req.Model, candidate.Channel.ID, req.RequestID)
					return result, meta
				case store.ErrorRuleIgnoreMonitor:
					monitorSkipped = true
					log.Printf("proxy: error rule %q ignore-monitor status=%d model=%s channel=%d (request_id=%s)", rule.Name, result.StatusCode, req.Model, candidate.Channel.ID, req.RequestID)
				}
			}
		}
		if retryable {
			if !req.Probe && !req.Diagnostic && result.Err == nil && result.StatusCode >= 400 && result.StatusCode != http.StatusTooManyRequests {
				// Some upstreams (e.g. DeepSeek) return the modality rejection
				// as a 500 rather than 400. Learn it here too so the gate skips
				// the model on the next multimodal request.
				s.learnRejectedModalities(req.UpstreamModel, req.Model, modelNotFoundText(result), req.Body, requestTypes)
			}
			// 429/5xx take the fixed cooldown (extended by Retry-After).
			// Transport failures (refused/TLS/timeout) get the jitter
			// exemption: the first failure of a consecutive streak earns no
			// cooldown, a repeat does — the channel never silently keeps
			// eating full timeouts on every request. ignore_monitor rules
			// skip bookkeeping entirely.
			modelScoped := false
			// A balance shortfall is priced per request, so it only condemns
			// the variant that could not afford it; a ban, a suspension or a
			// drained balance condemns the whole account. Decided here because
			// both the bookkeeping branch and the fallback-scope switch below
			// need the same answer.
			accountText := modelNotFoundText(result)
			if streamErrorFrameFound {
				accountText = streamErrorFrameMessage
			}
			accountChannelWide := accountErrorCoolsChannel(result.StatusCode, accountText)
			if !monitorSkipped && !req.Probe && !req.Diagnostic && category != "upstream_probe_blocked" {
				penalty := retryAfterCooldown(result.Header, s.now(), cooldown)
				// Some upstreams omit Retry-After and put the wait in the
				// message instead ("请 2 秒后重试", "1分钟内最多请求10次",
				// "retry after 5 seconds"). Use that text as a floor so we do
				// not re-hit a rate-limited channel before it opens again.
				if result.StatusCode == http.StatusTooManyRequests && (result.Err == nil || streamErrorFrameFound) {
					text := modelNotFoundText(result)
					if streamErrorFrameFound {
						text = streamErrorFrameMessage
					}
					if hint := retryHintFromText(text); hint > 0 {
						if hint > penalty {
							penalty = hint
						}
						// The upstream named its own request-count window
						// ("您已达到请求数限制：1分钟内最多请求10次"): the throttle is
						// on the shared upstream key/account, so every member on
						// this channel would answer 429 the same way right now.
						rateLimitedChannel = true
					}
					if isCapacitySaturationError(text) {
						// Shared upstream group capacity saturated
						// ("upstream capacity for the current group is
						// saturated" / "当前分组上游负载已饱和"): no wait window in
						// the text, but sibling variants on the same channel
						// share the saturated group, so leave the channel for
						// the rest of this request instead of burning them.
						rateLimitedChannel = true
					}
				}
				if category == "account_error" && accountChannelWide {
					// The upstream account itself is dead for now (out of
					// quota/balance, not linked, suspended): the next request
					// will fail the same way, so cool the whole channel down.
					// A dead account does not heal by itself, so a repeat after
					// the cooldown expires escalates the window (30m -> 1h ->
					// 2h -> ... -> 24h) instead of re-hitting it every half
					// hour; a successful relay or a cleared health resets the
					// streak. A longer Retry-After still wins.
					// Probes and diagnostics are excluded on purpose: every writer
					// below already ignores them, so calling the escalation here
					// only advanced the in-memory streak (persist=false never
					// touches the database) and two probe failures were enough to
					// make the next real failure jump straight to a 4x window.
					if p := s.applyAccountErrorWindow(candidate.Channel.ID, !req.Probe && !req.Diagnostic, penalty); p > penalty {
						penalty = p
					}
					s.observeAccountError(result.StatusCode)
				}
				if category == "transport" {
					if isSlowTransportResult(result) {
						// A timeout that already burned 30s+ must not be
						// re-hit right away: skip the first-failure
						// exemption and escalate on consecutive timeouts.
						penalty = s.slowTransportPenalty(candidate.Member.ID, cooldown)
						log.Printf("proxy: slow transport failure, cooling member=%d for %s (latency_ms=%d, request_id=%s)", candidate.Member.ID, penalty, result.LatencyMs, req.RequestID)
						s.observeSlowTransportFailure(candidate.Member.ID)
					} else {
						penalty = s.transportPenalty(candidate.Member.ID, cooldown)
						s.observeTransportFailure(candidate.Member.ID)
					}
				}
				// A gateway timeout answer (524/522/504 with result.Err == nil)
				// means the edge only gave up after the origin sat on the whole
				// attempt window: production 524s take ~125s. That is the same
				// cost as a slow transport timeout, so the first slow one already
				// earns the escalation base instead of the bare retry-after
				// default, and consecutive slow timeouts double the member
				// cooldown (capped at 30m) so the next request does not pay the
				// whole window again. A successful relay keeps the streak inside
				// slowTimeoutFailureWindow (relaxGatewayTimeoutStreak).
				if isSlowGatewayTimeoutResult(result) {
					if p := s.slowGatewayTimeoutPenalty(candidate.Member.ID, cooldown); p > penalty {
						penalty = p
					}
					s.observeGatewayTimeoutFailure(candidate.Member.ID)
					log.Printf("proxy: slow gateway timeout, cooling member=%d for %s (status=%d, latency_ms=%d, request_id=%s)", candidate.Member.ID, penalty, result.StatusCode, result.LatencyMs, req.RequestID)
				}
				// A model-scoped outage ("当前分组 default 下对于模型 X 无可用渠道")
				// says nothing about the channel's other models: cool only this
				// (member, model) pair in memory instead of the whole channel.
				// The same rejection also arrives as a 200 stream that opens with
				// an error frame ("No available channel for model X under group
				// Y"): then result.Err is set and result.Body is nil, so the text
				// has to come from streamErrorFrameMessage. Without this those
				// frames fell through to the channel-wide branch and the pair kept
				// being retried on every request.
				modelScopedText := modelNotFoundText(result)
				if streamErrorFrameFound {
					modelScopedText = streamErrorFrameMessage
				}
				if (result.Err == nil || streamErrorFrameFound) && isModelScopedUnavailable(result.StatusCode, modelScopedText) {
					modelScoped = true
					base := penalty
					if base <= 0 {
						base = cooldown
					}
					// Repeat failures of the same (member, model) escalate the
					// cooldown (base → 2x → 4x … capped at 30m) so a long-lived
					// group-level gap stops burning one upstream attempt every
					// base window; a successful relay resets the streak.
					penalty = s.modelScopedPenalty(candidate.Member.ID, req.UpstreamModel, base)
					s.recordModelCooldown(candidate.Member.ID, req.UpstreamModel, penalty)
					log.Printf("proxy: model-scoped failure, cooling member=%d model=%s for %s (request_id=%s)", candidate.Member.ID, req.UpstreamModel, penalty, req.RequestID)
				} else if category == "account_error" && !accountChannelWide {
					// Balance shortfall with credit still left (production:
					// channel 12 held $0.010318 and refused a $0.113270 request).
					// Cooling the whole channel hid its cheap deepseek/claude
					// variants for 30m on every such probe even though they cost
					// less than the balance. Only this (channel, model) row is
					// out of reach, so retire the member: the walk keeps the
					// site's other models, and the usual member cooldown below
					// stamps it in the database where "clear health" can undo it.
					// Cool the member itself with the account base window, not the
					// 30s retry default: a shortfall does not clear in seconds. The
					// channel tally is skipped so a drained-then-topped-up account
					// never auto-disables the site.
					modelScoped = true
					base := accountErrorCooldown
					if penalty > base {
						base = penalty
					}
					s.recordMemberFailure(req, candidate.Member.ID, candidate.Channel.ID, req.UpstreamModel, base, category, false)
					s.observeAccountError(result.StatusCode)
					log.Printf("proxy: quota shortfall on channel %d model %s — cooling the member only for %s (request_id=%s)", candidate.Channel.ID, req.UpstreamModel, base, req.RequestID)
				} else if category == "account_error" {
					// An account-level failure is shared by every route member on
					// the channel: cool the whole channel (all routes), not just
					// the row the request hit, and skip the consecutive-failure
					// tally so recoverable quota exhaustion cannot auto-disable
					// the channel.
					s.recordAccountError(req, candidate.Channel.ID, req.UpstreamModel, penalty, category)
				} else if rateLimitedChannel {
					// A 429 whose message names a rate-limit window is the shared
					// upstream key being throttled, not this one variant failing:
					// cool every route member of the channel and skip the
					// consecutive-failure tally so a client burst that trips the
					// upstream's own RPM limit cannot auto-disable the channel.
					s.recordChannelRateLimit(req, candidate.Channel.ID, req.UpstreamModel, penalty, category)
				} else {
					countChannel := true
					if exhaustFailover {
						if exhaustChannelCounted[candidate.Channel.ID] {
							countChannel = false
						} else {
							exhaustChannelCounted[candidate.Channel.ID] = true
						}
					}
					s.recordMemberFailure(req, candidate.Member.ID, candidate.Channel.ID, req.UpstreamModel, penalty, category, countChannel)
				}
			}
			if modelScoped {
				memberScopedFailure = true
			}
			// Two-layer fallback scope: an upstream that ANSWERED (any status,
			// or a stream that died mid-flight — surfaced as the
			// stream_interrupted category) speaks for this name's account;
			// retire the variant and keep walking the channel's other names.
			// No HTTP response at all (connection refused, TLS, DNS) or an auth
			// failure applies to everything on the channel.
			switch {
			case category == "upstream_probe_blocked":
				// The anti-probe guard reacts to the request text itself, so
				// every model on this channel would be blocked the same way.
				// Try the next channel; no cooldown or failure tally is recorded.
				memberScopedFailure = false
			case category == "account_error" && accountChannelWide:
				// Account-level failure (ban/suspension/link/drained balance)
				// is channel-wide: every model served by this channel shares
				// the account, so exclude the whole channel.
				memberScopedFailure = false
			case category == "account_error":
				// Price-dependent shortfall: only the variant whose request
				// cost more than the remaining balance is out of reach.
				memberScopedFailure = true
			case rateLimitedChannel && !modelScoped:
				// The 429 named the upstream's own rate-limit window: the shared
				// key/account is throttled, so the channel's sibling variants
				// would answer 429 too. Leave the channel for the rest of this
				// request instead of burning siblings into the same throttle.
				memberScopedFailure = false
			case category == "stream_interrupted", category == "stream_error_frame":
				memberScopedFailure = true
			case errors.Is(result.Err, ErrEmptyCompletion), errors.Is(result.Err, ErrDuplicateReasoning):
				// An empty 2xx (body or stream) still speaks for this name's
				// account — retire the variant, keep walking this channel.
				// Duplicate-reasoning content is the same name-specific
				// tool-call translation failure: retire only this member so a
				// sibling variant on the channel can still answer.
				memberScopedFailure = true
			case result.Err == nil && isGatewayTimeoutStatus(result.StatusCode):
				// A gateway timeout (524/522/504) means the origin already sat on
				// the whole attempt window (observed 125s) before answering: the
				// channel's sibling variants sit behind the same origin and burn
				// the same window (production: 4×524 on one channel inside one
				// request, ~8 minutes before the walk reached a channel that
				// answered in seconds). Retire the whole channel for the rest of
				// this request so the walk moves to another site (or the route's
				// fallback models) instead of paying the same window again.
				memberScopedFailure = false
			case result.Err == nil && result.StatusCode >= 400 &&
				result.StatusCode != http.StatusUnauthorized && result.StatusCode != http.StatusForbidden:
				memberScopedFailure = true
			}
			if pinnedUpstream(req) {
				return result, meta
			}
		} else if !stopWalk && result.Err == nil && result.StatusCode >= 400 && result.StatusCode < 500 {
			// A model_not_found / unknown-model response is permanent for this
			// channel × real-name combination. Detected once here: the blacklist
			// write below keys on the EFFECTIVE (mapped) name so sibling
			// variants sharing the alias stay untouched, and the failover tail
			// retires only this member even when monitor bookkeeping is skipped.
			errorText := modelNotFoundText(result)
			notFound := isModelNotFoundError(result.StatusCode, errorText)
			if !notFound {
				// Upstream rejected the request's modalities (text-only, or a
				// specific image/audio/video/file input or output). Remember it
				// as a learned capability so future multimodal requests skip
				// this model up front.
				s.learnRejectedModalities(req.UpstreamModel, req.Model, errorText, req.Body, requestTypes)
			}
			if notFound {
				memberScopedFailure = true
			}
			// 4xx client error: fail over to the next channel — a different
			// upstream may accept the same request (channel capabilities are
			// heterogeneous: one gateway may reject reasoning_effort=max while
			// another accepts it). Cool the member down so this channel is
			// skipped for a while, but do NOT count toward the channel's
			// consecutive-failure tally or auto-disable: the request itself may
			// be at fault, and counting would let a bad client request take
			// down every channel via repeated 4xx failover.
			if !monitorSkipped {
				if notFound {
					// The blacklist write stays probe-visible: a probe discovering
					// a dead model name on a channel is exactly what the blacklist
					// exists to record.
					if err := s.db.BlockModel(candidate.Channel.ID, effectiveModel, category); err != nil {
						log.Printf("proxy: block model channel=%d model=%s: %v", candidate.Channel.ID, effectiveModel, err)
					}
					log.Printf("proxy: model %s not found on channel %d — blacklisted (request_id=%s)", effectiveModel, candidate.Channel.ID, req.RequestID)
				}
				// Probes (and the console's 试调) are pinned synthetic traffic: a
				// 4xx here is information, not a fault, so member cooldown and
				// error bookkeeping stay untouched (recordMemberFailure guards the
				// same way on the retryable path).
				// Exhausted walk: request-shaped 4xx (bad body, too large, bad
				// content type, unprocessable) say the request does not fit this
				// model, not that the channel is unhealthy. Walk to the next
				// candidate without cooling this member — the same request was
				// already rejected, so the cooldown would only punish the next
				// healthy caller. 404 model_not_found still blocks + cools.
				skipRequestShapedCooldown := exhaustFailover && !notFound && isRequestShapedClientError(result.StatusCode)
				if !req.Probe && !req.Diagnostic && !skipRequestShapedCooldown {
					if s.faultProtectionEnabled.Load() {
						if err := s.db.RouteMember.RecordFailure(candidate.Member.ID, s.now(), cooldown, category); err != nil {
							log.Printf("proxy: record 4xx member failure member_id=%d: %v", candidate.Member.ID, err)
						}
					}
					s.observeError(candidate.Channel.ID, req.UpstreamModel)
				}
			}
			if pinnedUpstream(req) {
				return result, meta
			}
			goto nextCandidate
		} else {
			// Local adapter/configuration errors and non-4xx client errors are
			// returned directly: the same adapter logic would fail identically
			// on every channel, so failover cannot help.
			return result, meta
		}

	nextCandidate:
		if exhaustFailover && !memberScopedFailure && !rateLimitedChannel && !exhaustFailoverChannelWide(result, category) {
			// Exhausted walk: only truly channel-wide failures (connection phase,
			// 401, account_error, probe block) retire the whole site. Everything
			// else — 429/5xx/403, attempt timeouts, mid-stream deaths, empty
			// answers — is this variant's problem: keep the prefer-channel bias
			// and try the sibling models on the same site next.
			memberScopedFailure = true
		}
		if memberScopedFailure {
			excludedMembers[candidate.Member.ID] = struct{}{}
			constraint.PreferChannel = candidate.Channel.ID
		} else {
			excludedChannels[candidate.Channel.ID] = struct{}{}
			constraint.PreferChannel = 0
		}
		if result != nil && result.Err == nil && isRequestShapedClientError(result.StatusCode) {
			// Read the bounded error body once and hand preserve a fresh reader
			// below, so the attempt's normal replay bookkeeping still works.
			var body []byte
			if result.Body != nil {
				body, _ = io.ReadAll(io.LimitReader(result.Body, preserveErrorReadLimit))
				_ = result.Body.Close()
				result.Body = io.NopCloser(bytes.NewReader(body))
			}
			clientErr = &clientErrorSnapshot{
				attemptLogID: result.AttemptLogID,
				status:       result.StatusCode,
				header:       result.Header.Clone(),
				latencyMs:    result.LatencyMs,
				body:         body,
			}
			clientErrMeta = meta
			if exhaustFailover {
				if key := requestShapedErrorKey(result.StatusCode, body); key != "" {
					seen := shapedRejections[key]
					if seen == nil {
						seen = make(map[int64]struct{})
						shapedRejections[key] = seen
					}
					seen[candidate.Channel.ID] = struct{}{}
					if len(seen) >= requestShapedConsensusChannels {
						shapedStop = true
						log.Printf("proxy: request-shaped %d rejected identically by %d channels — the request itself is invalid, stopping the walk (request_id=%s model=%s)", result.StatusCode, len(seen), req.RequestID, req.Model)
					}
				}
			}
		}
		if last != nil && last.Body != nil {
			_ = last.Body.Close()
		}
		last = preserve(result)
		lastMeta = meta
		releaseGate()
		if result.Body != nil {
			_ = result.Body.Close()
		}
		if shapedStop {
			break
		}
	}
	if shapedStop {
		// Every channel asked so far rejected the same request body for the
		// same reason; a fallback model would only reject it again, so return
		// the 4xx already held instead of replaying the walk.
		return finishAfterWalk(last, lastMeta)
	}
	req.priorElapsedMs = int(s.now().Sub(walkStarted).Milliseconds())
	if res, meta, ok := s.tryModelFallbacks(ctx, &req, lastMeta); ok {
		if last != nil && last.Body != nil {
			_ = last.Body.Close()
		}
		return res, meta
	}
	if last != nil {
		// A Responses client whose request cannot be expressed as a chat
		// completion (stored conversation, non-function tools) has no fallback
		// path: the upstream has no native /v1/responses surface, so all we hold
		// is its 404. Passing that through tells the client nothing — "404 page
		// not found" reads as "this gateway has no Responses endpoint" — while
		// the real reason is a capability the request needs. The routing decision
		// above is untouched (the 404 still drove the walk); only the final
		// message changes, and only when every channel said the same thing.
		if responsesRefusal != nil && last.StatusCode == http.StatusNotFound {
			if last.Body != nil {
				_ = last.Body.Close()
			}
			return preserve(&relay.Result{
				StatusCode: adapterErrorStatus(responsesRefusal, http.StatusNotImplemented),
				Err:        responsesRefusal,
			}), lastMeta
		}
		return finishAfterWalk(last, lastMeta)
	}
	return &relay.Result{Err: routing.ErrNoEligible}, lastMeta
}

// refreshCredentialAndReplay re-establishes the channel's session-style
// credential (kind session/access_token) after an upstream 401, then
// re-resolves the key pool so the replay uses the refreshed secret. Reports
// whether the refresh succeeded AND the pool was replaced.
func (s *Service) refreshCredentialAndReplay(ctx context.Context, candidate *domain.RoutingCandidate, apiKeys *[]upstreamKey, model string) bool {
	if candidate == nil || candidate.Channel.CredentialID == nil || *candidate.Channel.CredentialID <= 0 {
		return false
	}
	cred, err := s.db.Credential.GetByID(*candidate.Channel.CredentialID)
	if err != nil || cred == nil {
		return false
	}
	kind := strings.ToLower(strings.TrimSpace(cred.Kind))
	if kind != "session" && kind != "access_token" {
		return false
	}
	ok, refreshErr := s.credentialRefresher.RefreshForRelay(ctx, cred.ID)
	if refreshErr != nil {
		log.Printf("proxy: 401 refresh credential=%d channel=%d: %v", cred.ID, candidate.Channel.ID, refreshErr)
		return false
	}
	if !ok {
		return false
	}
	freshKeys, err := s.resolveAPIKeyPool(candidate.Channel, model)
	if err != nil || len(freshKeys) == 0 {
		return false
	}
	*apiKeys = freshKeys
	log.Printf("proxy: 401 refreshed credential=%d channel=%d, replaying (request_id=%s)", cred.ID, candidate.Channel.ID, "")
	return true
}

// pinnedUpstream reports whether the caller pinned an exact upstream — the
// admin console's 试调, or a probe. Pinned traffic is a diagnostic: it never
// fails over to another channel, and it never binds a sticky session (a route
// that did not choose the channel must not inherit the affinity).
func pinnedUpstream(req Request) bool {
	return req.PreferChannelID > 0 || req.PreferMemberID > 0
}

func pickPreferred(decision routing.Decision, channelID, memberID int64) (domain.RoutingCandidate, bool) {
	if memberID > 0 {
		for _, evaluation := range decision.Candidates {
			if evaluation.Eligible && evaluation.Candidate.Member.ID == memberID {
				return evaluation.Candidate, true
			}
		}
		return domain.RoutingCandidate{}, false
	}
	for _, evaluation := range decision.Candidates {
		if evaluation.Eligible && evaluation.Candidate.Channel.ID == channelID {
			return evaluation.Candidate, true
		}
	}
	return domain.RoutingCandidate{}, false
}

// PinFailure carries the reason an explicitly chosen upstream could not be
// used. It wraps ErrPreferredChannel so every existing errors.Is check keeps
// working while the console gets a code it can translate.
type PinFailure struct{ Code string }

func (e *PinFailure) Error() string { return "proxy: preferred upstream unusable (" + e.Code + ")" }

func (e *PinFailure) Unwrap() error { return ErrPreferredChannel }

// pinFailure explains WHY the upstream the caller named cannot be used. The
// console's 试调 and the health probes both pin a row, and a single generic
// "preferred channel unavailable" made a disabled member, an empty key pool and
// a cooling channel look like one and the same fault.
func pinFailure(decision routing.Decision, req Request) error {
	reasons := map[routing.Reason]bool{}
	found := false
	for _, evaluation := range decision.Candidates {
		if req.PreferMemberID > 0 {
			if evaluation.Candidate.Member.ID != req.PreferMemberID {
				continue
			}
		} else if evaluation.Candidate.Channel.ID != req.PreferChannelID {
			continue
		}
		found = true
		for _, reason := range evaluation.Reasons {
			reasons[reason] = true
		}
	}
	code := "preferred_channel_unavailable"
	switch {
	case !found:
		// The route does not hold that upstream at all: the row was deleted, or
		// the pin belongs to a different model.
		code = "pinned_upstream_not_member"
	case reasons[routing.ReasonMemberDisabled]:
		code = "pinned_upstream_member_disabled"
	case reasons[routing.ReasonChannelDisabled]:
		code = "pinned_upstream_channel_disabled"
	case reasons[routing.ReasonCredentialAbsent]:
		code = "pinned_upstream_no_credential"
	case reasons[routing.ReasonCoolingDown]:
		code = "pinned_upstream_cooling_down"
	case reasons[routing.ReasonInvalidWeight]:
		code = "pinned_upstream_invalid_weight"
	}
	return &PinFailure{Code: code}
}

func isBinaryResponsePath(path string) bool {
	return strings.EqualFold(strings.Trim(path, "/"), "audio/speech")
}

func transformedContentType(path, adapterName, upstream string) string {
	if isBinaryResponsePath(path) {
		if strings.TrimSpace(upstream) != "" {
			return upstream
		}
		return "application/octet-stream"
	}
	// OpenAI-compatible passthrough may expose a non-JSON media type for
	// future binary endpoints; do not overwrite it during the no-op transform.
	if adapterName == "openai-compatible" && strings.TrimSpace(upstream) != "" {
		media := strings.ToLower(strings.TrimSpace(strings.SplitN(upstream, ";", 2)[0]))
		if media != "application/json" && media != "text/json" {
			return upstream
		}
	}
	return "application/json"
}

func clampInt(value, minValue, maxValue int) int {
	if value < minValue {
		return minValue
	}
	if value > maxValue {
		return maxValue
	}
	return value
}

func requestHeader(headers map[string]string, name string) string {
	for key, value := range headers {
		if strings.EqualFold(key, name) {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// retrySafeRequest reports whether a failed attempt may be replayed on another
// channel or upstream key.
//
// The matrix it encodes is a safety contract, not a tuning knob:
//
//	path                default   with Idempotency-Key
//	images/*            no        no   (a header cannot dedupe across channels)
//	audio/*             no        yes
//	videos/*, video/*   no        yes
//	music/*             no        yes
//	responses           no        yes
//	everything else     yes       yes
//
// Anything that generates and bills an artifact defaults to no: the upstream
// may have accepted and charged it before the failure reached us. Read-like
// calls (chat, completions, embeddings, moderations, and custom paths such as
// TypeSafe's /v1/systemone) keep their retries.
func retrySafeRequest(req Request) bool {
	if !isWriteMethod(req.Method) {
		return true
	}
	path := normalizedRelayPath(req.OpenAIPath)
	// Image operations may already have been accepted and charged. An
	// idempotency header cannot guarantee deduplication across channels/keys.
	if strings.HasPrefix(path, "images/") {
		return false
	}
	if requestHeader(req.Headers, "Idempotency-Key") != "" {
		return true
	}
	if strings.HasPrefix(path, "audio/") {
		return false
	}
	// Video and music generation produce a billable artifact and are charged on
	// acceptance, so a replay is a second charge. They are not registered
	// endpoints: they arrive through the /v1/* passthrough, which means nothing
	// else in the relay knows about them and they would otherwise inherit
	// retries by falling through to the line below.
	//
	// Named explicitly rather than "anything unregistered", because an unknown
	// custom path is usually a read-like call (TypeSafe's /v1/systemone is the
	// reference case) and those should keep their retries.
	if hasPathPrefix(path, "videos/", "video/", "music/") {
		return false
	}
	if path == "responses" || strings.HasPrefix(path, "responses/") {
		return false
	}
	return true
}

// hasPathPrefix reports whether path starts with any of prefixes. It exists so
// the non-idempotent families read as one list instead of a chain of HasPrefix
// calls, which is how a new family gets forgotten.
func hasPathPrefix(path string, prefixes ...string) bool {
	for _, prefix := range prefixes {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}
	return false
}

// isWriteMethod reports whether the method mutates upstream state. Reads are
// always replayable, so the retry matrix only ever reasons about these.
func isWriteMethod(method string) bool {
	switch strings.ToUpper(strings.TrimSpace(method)) {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
		return true
	}
	return false
}

// normalizedRelayPath lowercases the OpenAI path, drops the surrounding slashes
// and the /v1 prefix, so "v1/images/edits", "/v1/images/edits" and
// "images/edits" all match the retry matrix the same way.
func normalizedRelayPath(path string) string {
	return strings.TrimPrefix(strings.Trim(strings.ToLower(path), "/"), "v1/")
}

// imageMutation reports whether this request is an image write — the only
// family the IMAGES_FAILOVER_ENABLED escape hatch applies to. Reads never reach
// this decision: they are retry-safe already.
func imageMutation(req Request) bool {
	if !isWriteMethod(req.Method) {
		return false
	}
	return strings.HasPrefix(normalizedRelayPath(req.OpenAIPath), "images/")
}

// imageFailureMayReplay decides, for an opted-in image request, whether the
// failed attempt may be replayed on another key or channel.
//
// The exception exists because image writes are expensive one-shot artifacts,
// so the default answer to every failure is "no". But "no" costs the operator a
// dead request whenever the upstream merely refused to start — and those cases
// are unambiguous. So the whitelist is built the other way round: replay only
// what cannot possibly have generated anything.
//
//	transport error, no status      no   — may have been accepted
//	2xx with no usable body         no   — it ran, the answer was just empty
//	504                             no   — gave up waiting; work is likely running
//	5xx while includeAmbiguous      yes  — it answered, so the operator chose to
//	                                       trade a possible second bill for a retry
//	429, 503, 529, 530              yes  — refused before generating (overload/rate limit)
//	400, 401, 403, 404, 405, …      yes  — the request itself was refused
//
// includeUncertain is the blunt tier: every "no" above flips to "yes". It does
// not argue that the failure was safe — it accepts that the upstream may be
// holding a finished image and a charge, and replays anyway, because the
// operator decided a usable picture beats a dead request. Local adapter
// failures stay fatal even here: they are our own bug, not an upstream answer,
// and re-sending them only burns the retry budget.
func imageFailureMayReplay(result *relay.Result, includeAmbiguous, includeUncertain bool) bool {
	if result == nil {
		return false
	}
	if includeUncertain {
		if result.Err != nil {
			return !isLocalFailure(result.Err)
		}
		return true
	}
	// No HTTP answer at all, or a stream that died after the upstream had
	// already accepted the generation.
	if result.Err != nil {
		return false
	}
	if result.StatusCode >= 200 && result.StatusCode < 300 {
		// A success: the caller returns it, nothing to stop.
		return true
	}
	switch result.StatusCode {
	case http.StatusTooManyRequests,
		http.StatusServiceUnavailable,
		// Cloudflare / Anthropic overload codes: the edge refused the request
		// before it reached a worker.
		529, 530:
		return true
	case http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusMethodNotAllowed,
		http.StatusRequestEntityTooLarge,
		http.StatusUnsupportedMediaType,
		http.StatusUnprocessableEntity:
		return true
	}
	if includeAmbiguous && result.StatusCode >= 500 && result.StatusCode != http.StatusGatewayTimeout {
		// The warned tier: the upstream answered, so it is not a lost
		// connection — but a 500/502 can also arrive after the picture was
		// generated and charged. The operator opted into that trade.
		//
		// 504 is carved out on purpose: it means "I gave up waiting", which is
		// the strongest signal that the generation is still running.
		return true
	}
	return false
}

// UpstreamURLEchoHeader names the response header carrying the URL the gateway
// actually called (scheme + host + path). The proxy sets it on the relay result
// so the relay handler can forward it to the client and the operator can see,
// without reading a log, which endpoint a custom-path call reached.
const UpstreamURLEchoHeader = "X-Meta-Upstream-URL"

// DroppedToolsEchoHeader names the server-side tools a Responses→chat fallback
// had to drop (web_search, mcp, ...). A chat upstream cannot run them, so the
// turn proceeds without them — and without this header nobody could tell
// afterwards why the model never searched. It is set on the relay result and
// forwarded to the client by the relay handler.
const DroppedToolsEchoHeader = "X-Meta-Dropped-Tools"

// AdaptedParamsEchoHeader names the client parameters the gateway dropped or
// clamped before re-sending a request the upstream refused with 400/422
// ("drop_params" style fixup, see adaptRequestParams).
//
// The body the upstream finally sees is then not the body the caller sent. Until
// now that rewrite lived only in a server log line: a caller whose
// response_format or tool_choice had been dropped just got a plainer answer and
// blamed the model. Naming the parameters in the response makes the change
// visible to the caller, exactly like DroppedToolsEchoHeader does for server-side
// tools. It is set on the relay result and forwarded by the relay handler.
const AdaptedParamsEchoHeader = "X-Meta-Adapted-Params"

// joinEchoList dedupes and comma-joins the parameter names reported through
// AdaptedParamsEchoHeader. Several fixups can touch the same parameter across
// attempts (drop it for one channel, clamp it for the next); the caller only
// needs each name once, and an empty list must not produce a stray header.
func joinEchoList(values []string) string {
	seen := make(map[string]struct{}, len(values))
	kept := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		kept = append(kept, value)
	}
	return strings.Join(kept, ",")
}

// upstreamFieldValue reads a per-request endpoint field, preferring the request
// body over the caller's headers (a body value is the more explicit statement of
// intent; the header is what a payload rule or a pin sets). Both spellings of a
// field are accepted — upstream_path and upstream-path, upstream_url and
// upstream-url — because a JSON body key and an HTTP header naturally differ.
func upstreamFieldValue(body []byte, headers map[string]string, field string) string {
	alternative := strings.ReplaceAll(field, "_", "-")
	if len(body) > 0 {
		var doc map[string]json.RawMessage
		if err := json.Unmarshal(body, &doc); err == nil {
			for _, key := range []string{field, alternative} {
				if raw, ok := doc[key]; ok {
					var value string
					if err := json.Unmarshal(raw, &value); err == nil {
						return strings.TrimSpace(value)
					}
				}
			}
		}
	}
	for key, value := range headers {
		normalized := strings.ReplaceAll(key, "_", "-")
		if strings.EqualFold(normalized, alternative) {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// upstreamFields decodes the two endpoint override fields from a request body
// and the caller headers. Both are validated so a malformed value is rejected up
// front instead of being forwarded to an unintended endpoint.
//
// It reads the caller's post-rewrite body, so a payload rule that writes
// `upstream_path` (or `upstream_url`) for one model retargets THAT model's
// request and no other.
func upstreamFields(body []byte, headers map[string]string) (path string, urlOverride string, err error) {
	path = upstreamFieldValue(body, headers, "upstream_path")
	urlOverride = upstreamFieldValue(body, headers, "upstream_url")
	if urlOverride == "" && path != "" && (strings.HasPrefix(path, "http://") || strings.HasPrefix(path, "https://")) {
		// `upstream_path` carrying a whole URL is the natural mistake; accept it
		// as the url override rather than rejecting a field name.
		urlOverride, path = path, ""
	}
	if path != "" && !adapters.IsSafeURLPathSuffix(path) {
		return "", "", errors.New("upstream_path must be a simple path (letters, digits, '-', '.', '/'; at most 8 segments)")
	}
	if urlOverride != "" {
		parsed, parseErr := url.Parse(urlOverride)
		if parseErr != nil || !parsed.IsAbs() || parsed.Host == "" || parsed.User != nil {
			return "", "", errors.New("upstream_url must be an absolute http(s) URL")
		}
	}
	return path, urlOverride, nil
}

func (s *Service) resolveUpstreamURL(channel domain.Channel, apiPath string, adapter adapters.ForwardAdapter, model string) (string, error) {
	baseURL := strings.TrimSpace(channel.BaseURL)
	if baseURL == "" {
		if channel.SiteID == nil {
			return "", fmt.Errorf("proxy: channel base url unavailable")
		}
		site, err := s.db.Site.GetByID(*channel.SiteID)
		if err != nil || site == nil || strings.TrimSpace(site.BaseURL) == "" {
			return "", fmt.Errorf("proxy: channel base url unavailable")
		}
		baseURL = site.BaseURL
	}
	// Channel-level path override/map runs BEFORE the adapter's join, but the
	// join itself must also change: the passthrough adapter's <base>/v1/<path>
	// rule is exactly the assumption a mapped channel is escaping (a provider
	// whose API root is /api/paas/v4 must not gain a /v1 segment).
	if channelMap := ParseUpstreamMap(channel.UpstreamPathOverride, channel.UpstreamPathMap, "", ""); !channelMap.Empty() {
		apiPath = channelMap.ResolvePath(apiPath, model)
		if _, isOpenAI := adapter.(adapters.OpenAIPassthroughAdapter); isOpenAI || adapter.Name() == "openai-compatible" {
			joined, joinErr := adapters.JoinRawPath(baseURL, apiPath)
			if joinErr != nil {
				return "", fmt.Errorf("%w: %v", adapters.ErrInvalidURL, joinErr)
			}
			return joined, nil
		}
	}
	upstreamURL, err := adapter.BuildUpstreamURL(baseURL, apiPath)
	if err != nil {
		// Preserve the adapter's concrete reason for logs/tests while marking
		// this as a local configuration failure so retry and health accounting
		// never treat it as an upstream outage.
		return "", fmt.Errorf("%w: %v", adapters.ErrInvalidURL, err)
	}
	return upstreamURL, nil
}
