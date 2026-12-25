// Package proxy orchestrates routing, retries, upstream relay, and attempt logs.
package proxy

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/crypto"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/observability"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/routing"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/webhook"
)

var (
	ErrCredential       = errors.New("proxy: upstream credential unavailable")
	ErrPreferredChannel = errors.New("proxy: preferred channel not eligible")
	// ErrModelBlacklisted marks a request whose only remaining candidate
	// reported this model as not found; the relay surfaces it as 503.
	ErrModelBlacklisted = errors.New("proxy: model blacklisted on channel")
	// ErrPayloadFiltered marks a request rejected by a channel payload rule's
	// filter action; the relay surfaces it as 403 with the rule reason.
	ErrPayloadFiltered = errors.New("proxy: request filtered by payload rule")
	// ErrContextWindowExceeded marks a request whose estimated prompt + max
	// output tokens exceed the context window of every remaining candidate; the
	// relay surfaces it as 400 instead of wasting an upstream round-trip.
	ErrContextWindowExceeded = errors.New("proxy: request exceeds model context window")
	// ErrCapabilityMismatch marks a request whose only remaining candidates were
	// skipped by the capability gate because the operator marked their model as
	// unable to take the modality the request carries; the relay surfaces it as
	// 400 instead of paying for an upstream rejection.
	ErrCapabilityMismatch = errors.New("proxy: no candidate model accepts this input modality")
	// ErrGuardRejected marks a request refused by a sensitive-prompt guard
	// rule; the relay surfaces it as 400 with the policy message.
	ErrGuardRejected = errors.New("proxy: request rejected by prompt guard")
	ErrModelTooLong  = errors.New("proxy: model name too long")
	// ErrResponseTooLarge marks an upstream body that exceeds the bounded
	// transformation buffer. It is a local, non-retryable failure: replaying a
	// charged generation would be worse than returning a gateway error.
	ErrResponseTooLarge = errors.New("proxy: upstream response too large")
	// ErrEmptyCompletion marks a 2xx response that carries no usable content
	// (empty choices, empty message, or a 2xx-wrapped error object). The
	// upstream answered, so the failure is variant-scoped, and the request
	// fails over instead of handing the client an empty reply.
	ErrEmptyCompletion = errors.New("proxy: upstream answered 200 with an empty completion")
	// ErrDuplicateReasoning marks a 2xx chat completion (or streaming turn)
	// whose content is a verbatim copy of its own reasoning and which carries
	// no tool calls: the upstream failed to translate its tool-call turn and
	// returned the scratchpad as the final answer. Accepting it silently ends
	// an agent turn with no tool action, so the attempt is treated as a
	// retryable, member-scoped upstream fault.
	ErrDuplicateReasoning = errors.New("proxy: upstream duplicated reasoning into content without tool calls")
	// ErrPluginRejected marks a request a sidecar plugin's hook refused before
	// it reached an upstream. It is a deliberate local decision, not an
	// upstream fault: the request must not fail over to another channel.
	ErrPluginRejected = errors.New("proxy: request rejected by plugin")
	// ErrStreamTruncated marks a forced upstream stream that ended before the
	// generation finished: no finish_reason and no [DONE], or an error frame
	// while the answer was still being written. A non-streaming client is owed
	// a whole completion, so handing back the partial aggregation as a 200
	// silently truncates the answer (and bills the partial turn as if it were
	// complete). It is a retryable, member-scoped upstream fault instead.
	ErrStreamTruncated = errors.New("proxy: upstream stream ended before the answer finished")
)

type Selector interface {
	Select(ctx context.Context, model string, excluded map[int64]struct{}, constraints ...*routing.SelectionConstraint) (routing.Decision, error)
	// SelectSticky is Select with an optional session key for affinity routing.
	// The optional constraint skips individual member variants (ExcludedMembers)
	// and keeps failover inside the previous channel while it still has healthy
	// variants (PreferChannel).
	SelectSticky(ctx context.Context, model string, excluded map[int64]struct{}, sessionKey string, constraints ...*routing.SelectionConstraint) (routing.Decision, error)
	// SetConcurrencyAware wires the in-flight burst guard into scoring.
	SetConcurrencyAware(enabled bool, limit int, provider routing.ConcurrencyProvider)
}

// CredentialRefresher re-establishes an expired session/access-token
// credential (the check-in machinery). The proxy calls it once per request
// when an upstream answers 401 and the channel's credential kind supports
// refreshing, then replays the request with the refreshed credential.
type CredentialRefresher interface {
	// RefreshForRelay performs one refresh pass; ok reports whether the
	// credential was re-established (checkin StatusSuccess).
	RefreshForRelay(ctx context.Context, credentialID int64) (ok bool, err error)
}

type Relay interface {
	ChatCompletionsContext(ctx context.Context, upstreamURL, apiKey string, body []byte, stream bool) *relay.Result
	ForwardContext(ctx context.Context, method, upstreamURL, apiKey string, body []byte) *relay.Result
	ForwardWithHeaders(ctx context.Context, method, upstreamURL string, headers http.Header, body []byte) *relay.Result
}

type Service struct {
	selector Selector
	relay    Relay
	// slowRelay serves the endpoints that legitimately take minutes. Image
	// generation and editing is the only such family: the client is waiting for
	// an artifact, the operation is non-idempotent so it is never retried, and
	// the upstream may genuinely need 60-180s to answer. Sharing the chat
	// client's 60s response-header timeout made those requests fail with
	// "http2: timeout awaiting response headers" while the upstream was still
	// working (production, 2026-10-07: two image edits at 60.06s, 502).
	// nil = use relay for everything (the historical behaviour).
	slowRelay Relay
	// reasoningRelay has a longer response-header ceiling for reasoning
	// requests and for channels whose timeout policy already allows a longer
	// first-byte or total wait than the default header timeout. nil = use relay.
	reasoningRelay Relay
	// slowHeaderThreshold is the default response-header timeout configured by
	// the router; request timeouts above it select reasoningRelay.
	slowHeaderThreshold atomic.Int64
	// nativeResponsesMiss records the channels that answered 404/405 for
	// /v1/responses, so the native probe is paid once instead of per request.
	nativeResponsesMu   sync.Mutex
	nativeResponsesMiss map[int64]time.Time
	// streamOnlyChannels records the channels that answered a non-streaming
	// chat request with "stream is required". Another member of the same
	// channel says the same thing — the limit is the channel, not the
	// credential — so the walk plans those channels as a forced upstream
	// stream and aggregates the answer back for the non-streaming client
	// instead of burning a retry per member and ending in a 400.
	streamOnlyMu       sync.Mutex
	streamOnlyChannels map[int64]time.Time
	// lastRealCallAt throttles the write of channels.last_real_call_at, the
	// clock a site's "no call for N days" ban counts against. In memory on
	// purpose: the window is measured in days, and a write per attempt would
	// serialise SQLite's single writer for a value a one-minute-old row already
	// answers.
	realCallMu                  sync.Mutex
	lastRealCallAt              map[int64]time.Time
	db                          *store.DB
	enc                         *crypto.Encrypter
	retryTimes                  atomic.Int64
	channelRetryTimes           atomic.Int64
	crossChannelFailoverEnabled atomic.Bool
	// exhaustChannelFailoverEnabled opts a retry-safe relay into walking every
	// remaining candidate member instead of stopping at retry_times. Off by
	// default; see ForwardWithMeta.
	exhaustChannelFailoverEnabled atomic.Bool
	// failoverBudgetNs caps one exhausted walk; 0 = no extra wall-clock cap.
	failoverBudgetNs atomic.Int64
	// imagesFailoverEnabled opts IMAGE mutations into the key/channel walk that
	// the retry-safety gate otherwise denies them. Off by default: an image is
	// billed on acceptance, and a replay cannot be de-duplicated across keys or
	// channels. When on, only failures that provably happened BEFORE the
	// upstream accepted the generation may be replayed — see
	// imageFailureMayReplay.
	imagesFailoverEnabled atomic.Bool
	// imagesFailoverIncludeAmbiguous widens the gate above to server-side
	// failures that may already have produced (and billed) a picture but did
	// answer with a status: 5xx other than 504. An operator turns this on only
	// after the console warning, because it trades a possible second charge for
	// a second chance at a usable image. 504, transport timeouts, a stream that
	// died mid-flight and an empty 2xx stay fatal in both modes: in those cases
	// the picture may exist, so replaying is pure double spend.
	imagesFailoverIncludeAmbiguous atomic.Bool
	// imagesFailoverIncludeUncertain is the blunt tier: replay even when the
	// upstream may already hold a finished picture and a charge. That covers
	// 504, transport timeouts, a stream that died mid-flight and an empty 2xx.
	// Nothing is provably gone in those cases, so the operator is trading a
	// possible duplicate bill for a second attempt — the console asks for an
	// explicit confirmation and calls it out. The only stop left is the
	// caller's own context: once the client is gone, re-sending spends money
	// for nobody. Local adapter failures stay fatal too — they are our bug, not
	// an upstream answer.
	imagesFailoverIncludeUncertain atomic.Bool
	// keyPoolCursor advances once per pool resolution and picks the starting
	// key inside a priority tier, so equal-priority keys rotate instead of
	// pinning every request on the first one. Process-wide and monotonic: a
	// per-site cursor would need lifecycle management for no observable gain,
	// since the offset only has to vary between requests.
	keyPoolCursor atomic.Uint64
	cooldownNs    atomic.Int64
	now           func() time.Time
	registry      *adapters.Registry
	// metrics is the optional Prometheus-style registry; nil disables counters.
	metrics *observability.Registry
	// autoDisableThreshold: consecutive member failures before a channel is
	// auto-disabled (0 = feature off).
	autoDisableThreshold   atomic.Int64
	faultProtectionEnabled atomic.Bool
	// latencyAware enables latency-weighted channel picking.
	latencyAware atomic.Bool
	latencyMu    sync.Mutex
	latencyEMA   map[channelModel]float64
	errorMu      sync.Mutex
	errorEMA     map[channelModel]float64
	// transportFails tracks consecutive transport failures per member
	// (in-memory; a member success clears the streak). The first failure of
	// a streak earns no cooldown — jitter stays free — while repeats do.
	transportMu    sync.Mutex
	transportFails map[int64]int
	// accountFails tracks consecutive account-level failures (quota or
	// balance exhausted) per channel. Repeats after the cooldown expires
	// escalate the cooldown instead of re-hitting the dead account every
	// half hour; a successful relay clears the streak.
	accountMu    sync.Mutex
	accountFails map[int64]int
	// gatewayTimeoutFails tracks consecutive slow gateway timeouts (524/522/504
	// that already burned 30s+ before the edge answered) per member. Same shape
	// as transportFails: the first slow timeout earns the base cooldown (the
	// client already paid the whole upstream wait window) and each repeat
	// doubles it; a successful relay clears the streak.
	gatewayTimeoutMu    sync.Mutex
	gatewayTimeoutFails map[int64]int
	// slowTransportFails / slowTransportLast track slow transport timeouts
	// (>= slowTransportThreshold) per member and when the last one happened. A
	// single success does not wipe this streak while it is still inside
	// slowTimeoutFailureWindow: production member 1370 alternates 180s timeouts
	// with normal 200s (14:13/14:16/14:20/14:23), and a plain reset-on-success
	// kept the streak at zero so every timeout restarted at the base cooldown.
	slowTransportFails map[int64]int
	slowTransportLast  map[int64]time.Time
	// gatewayTimeoutLast records when the slow gateway-timeout streak was last
	// advanced; the streak survives a success inside slowTimeoutFailureWindow
	// for the same reason (member 1367 answers 200s between 125s 524s).
	gatewayTimeoutLast map[int64]time.Time
	// sticky is the optional session-affinity store; nil disables sticky routing.
	sticky atomic.Pointer[routing.StickyStore]
	// catalogPriceEstimate enables costing from the latest catalog reference
	// quote when no explicit billing rule exists (usage marked "estimated").
	catalogPriceEstimate atomic.Bool
	// reasoningFirstByteMultiplier multiplies the default first-byte timeout
	// for requests carrying reasoning fields (0/1 = off).
	reasoningFirstByteMultiplier atomic.Int64
	// grayPromoteRequests is the stable-first promotion threshold (successful
	// grayscale relay attempts before the channel graduates; 0 disables).
	grayPromoteRequests atomic.Int64
	// inflight counts in-flight relays per channel for the burst guard.
	inflightMu sync.Mutex
	inflight   map[int64]int
	// concurrencyAware enables the burst guard (selector-side scoring);
	// concurrencyLimit is the per-channel ceiling.
	concurrencyAware atomic.Bool
	concurrencyLimit atomic.Int64
	// notifier delivers operational webhooks (auto-disable/recovery).
	notifier atomic.Pointer[webhook.Notifier]
	// credentialRefresher re-establishes expired session credentials on 401
	// (see CredentialRefresher). nil disables the refresh-retry path.
	credentialRefresher CredentialRefresher
	// gate is the hard per-channel concurrency limiter (FIFO wait queue).
	gate *ChannelGate
	// nonStreamTimeout caps a non-streaming upstream attempt (request + body
	// read); 0 uses the package default nonStreamRequestTimeout. Streaming
	// requests are exempt. Injectable for tests.
	nonStreamTimeout time.Duration
	// liveTraceObserver receives per-round attempt callbacks (optional).
	liveTraceObserver atomic.Pointer[LiveTraceObserver]
	// interceptor is the optional plugin hook host (nil disables plugin hooks).
	interceptor atomic.Pointer[Interceptor]
	// hookModels caches the HookRoute model catalogue briefly, so the route
	// hook's own pre-check never puts a route listing on the hot path.
	hookModelsMu    sync.Mutex
	hookModelsAt    time.Time
	hookModelsCache []string
	// capabilityMu guards capabilityCache, the short-lived memo of curated
	// model capability rows used by the capability gate. Without it every
	// attempt would put a capability read on the hot path.
	capabilityMu    sync.Mutex
	capabilityCache map[string]capabilityCacheEntry
	// paramMu guards maxOutputTokens, the learned per-model max_tokens ceiling
	// (from upstream "max_tokens must be at most N" rejections), and
	// modelCooldowns, which cools only one (member, model) pair for failures
	// that are scoped to the model rather than the whole channel.
	paramMu         sync.Mutex
	maxOutputTokens map[string]int
	modelCooldowns  map[memberModel]time.Time
	// modelScopedFails counts recent model-scoped failures per (member, model)
	// so the cooldown can escalate; guarded by paramMu. The streak survives a
	// single success and only expires after modelScopedFailureWindow without
	// another failure, so a burst of failures still escalates.
	modelScopedFails map[memberModel]int
	// modelScopedLastFailure is when each pair last hit a model-scoped
	// failure (drives streak expiry); guarded by paramMu.
	modelScopedLastFailure map[memberModel]time.Time
	rateLimitMu            sync.Mutex
	rateLimits             map[channelModel]RateLimitSnapshot
}

// channelModel scopes adaptive latency/error EWMA to one channel on one model,
// so a slow or failing route on model X never drags down the same channel on
// model Y.
type channelModel struct {
	channelID int64
	model     string
}

type BillingSnapshot struct {
	Layer domain.PriceLayer
	Ratio float64
	At    time.Time
}

type Request struct {
	BillingSnapshot *BillingSnapshot
	RequestID       string
	Model           string
	Body            []byte
	Stream          bool
	Method          string
	// OpenAIPath is the path under the upstream OpenAI root, e.g. "chat/completions".
	OpenAIPath string
	// DownstreamProtocol is the client-side wire contract: "openai" (default)
	// or "anthropic" (native /v1/messages clients). Non-anthropic channels
	// translate the request/response when "anthropic" is set.
	DownstreamProtocol string
	// Headers carries the client request headers (canonical keys) so payload
	// rules can match on header conditions. Nil when the relay did not supply
	// them (admin try / internal callers) — header rules simply won't fire.
	Headers map[string]string
	// PreferChannelID pins upstream selection (admin try). Zero means normal routing.
	PreferChannelID int64
	// PreferMemberID pins one ROUTE MEMBER (admin try). A route may hold
	// several members on the SAME channel — the alias form unifies N upstream
	// names into one callable model, one member per {"real":"…"} — and a
	// channel pin can only ever address the first of them. Member pins win
	// over PreferChannelID and, like a channel pin, are never silently
	// redirected: an unavailable member stays a visible failure rather than
	// turning the probe into a test of something else.
	PreferMemberID int64
	// Probe marks a synthetic availability check (model probing). Probe traffic
	// must not look like real traffic to the health bookkeeping: a probe that
	// fails is information, not a fault, so member cooldowns and the channel
	// consecutive-failure counter are left untouched. Probes are also never
	// metered (no DownstreamKeyID), so they cost nothing but upstream tokens.
	// They are not logged either — their outcome lives in probe_results.
	Probe bool
	// Diagnostic marks the console's 试调: a synthetic call the operator pressed
	// the button for. It shares Probe's exemption from the health bookkeeping
	// (see recordMemberFailure) but KEEPS its proxy_logs row, because "what did
	// that 试调 do" is a question the log page has to be able to answer.
	Diagnostic bool
	// KeyRetries is filled by the forwarding walk itself: which same-key re-send
	// the attempt being recorded is (0 = the first try on that key). It is not
	// something a caller asks for — a caller asks once, and the walk decides how
	// many times the same upstream key gets the request again.
	KeyRetries int
	// priorElapsedMs carries the elapsed time of an earlier walk into a
	// fallback replay (fallback_models), so the replayed request's meta still
	// reports the client-visible total rather than only the fallback leg.
	priorElapsedMs int
	// DownstreamKeyID is the authenticated client key, used for usage metering.
	DownstreamKeyID int64
	UserID          int64
	TeamAccess      *domain.TeamAccess
	// RequestedModel is the model name the client asked for, preserved when a
	// plugin's route hook rewrites it. Empty means Model was never rewritten.
	// Routing, billing, and the log row follow Model; this field exists so the
	// original request stays attributable.
	RequestedModel string
	// ModelRewrittenBy is the id of the plugin whose route hook chose Model.
	ModelRewrittenBy string
	// HookDecisions is the audit trail of plugin decisions taken for this
	// request, in order. Never re-read to change behavior.
	HookDecisions []HookDecision
	// ContentType preserves client Content-Type for multipart passthrough.
	ContentType string
	// SessionKey is an explicit sticky-session identifier from the client
	// (e.g. X-Meta-Session-Id). When empty, the gateway derives a content
	// digest session key from the request body.
	SessionKey string
	// RouteGroup narrows candidate selection to one route group (from the
	// downstream key). Empty = every route's 'default' group.
	RouteGroup string
	// InModelFallback marks a replay started by the route's fallback_models
	// chain. It is set by the fallback walk itself, never by a caller, and
	// keeps a fallback replay from starting a chain of its own.
	InModelFallback bool
	// FallbackDepth counts model-level fallback hops already taken for this
	// request (capped by maxModelFallbackDepth).
	FallbackDepth int
	// FallbackTried lists model names already attempted before this replay, so
	// a fallback chain never loops back to an earlier model.
	FallbackTried []string
	// FallbackFrom is the model this request originally asked for, carried on a
	// fallback replay so the attempt log can record which model it stood in for.
	FallbackFrom string
	// AllowedModels / DeniedModels mirror the downstream key's model allowlist
	// and denylist. The HTTP layer already rejects a disallowed requested model,
	// but a fallback replay picks its model inside the proxy, after that check,
	// so the chain has to re-apply the same restriction here. Empty allowlist
	// means "no allowlist"; a non-empty denylist always wins.
	AllowedModels []string
	DeniedModels  []string
	// RouteID is filled after selection so usage accounting can update a
	// model-level stable-first route without changing the public relay API.
	RouteID int64
	// UpstreamModel is the model name actually sent upstream for this attempt,
	// filled after selection: it differs from Model when the route or member
	// rewrote the alias via a {"real":"…"} mapping. Recorded on the log row so
	// a shared alias stays attributable.
	UpstreamModel string
	// UpstreamPath / UpstreamURL are per-request endpoint overrides, supplied by
	// the client body or by a payload rule (the latter through the request
	// header map). UpstreamURL wins over UpstreamPath. Both are validated by the
	// relay handler before they reach the proxy; a value that fails here was set
	// by a channel rule, and the request is rejected as a bad request rather than
	// forwarded to an invented endpoint.
	UpstreamPath string
	UpstreamURL  string
	// UpstreamURLActual is the endpoint this attempt called, filled after URL
	// resolution. Recorded on the log row so a relocated request (channel
	// endpoint map, per-request override, custom path) stays attributable.
	UpstreamURLActual string
	// MemberID is the route member that actually served the request, filled
	// after selection. Billing needs the exact row: (route_id, channel_id) is
	// not unique across route groups and alias members, so the member's own
	// prices can only be resolved by id.
	MemberID int64
	// GrayAttempt indicates that the selected candidate came from the gray pool.
	GrayAttempt bool
	// ReasoningEffort is the client-requested OpenAI-style reasoning effort
	// (low / medium / high / max / xhigh) for observability logging.
	ReasoningEffort string
	// MappedReasoningEffort records a capability downgrade ("max→high") applied
	// for the serving channel. Empty = unchanged.
	MappedReasoningEffort string
	// PromptTokens/CompletionTokens/TotalTokens optional post-response accounting.
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
}

// AttemptMeta describes which upstream was used for an admin try / last attempt.
type AttemptMeta struct {
	BillingSnapshot *BillingSnapshot `json:"-"`
	AttemptLogID    int64            `json:"-"`
	// PriorElapsedMs is how long the client had already waited before THIS
	// attempt started: the time spent on earlier failed attempts of the same
	// request (a 125s 524 or a 180s transport timeout before the failover that
	// answered). writeObservedUpstreamResult adds it to total_ms so total_ms
	// stays the full client-visible duration; without it a 207s client wait
	// read as 27s on the log row.
	PriorElapsedMs int    `json:"-"`
	RouteGroup     string `json:"route_group,omitempty"`
	ResolvedModel  string `json:"resolved_model,omitempty"`
	RouteID        int64  `json:"route_id,omitempty"`
	GrayAttempt    bool   `json:"gray_attempt,omitempty"`
	ChannelID      int64  `json:"channel_id"`
	ChannelName    string `json:"channel_name"`
	MemberID       int64  `json:"member_id"`
	Priority       int    `json:"priority"`
	Weight         int    `json:"weight"`
	// UpstreamModel is the name this attempt actually sent upstream. An alias
	// shared by several upstream names looks identical in the channel name, so
	// the console needs this to say WHAT it just tested.
	UpstreamModel string `json:"upstream_model,omitempty"`
	// FallbackFrom is the model the client originally requested when this
	// attempt is a route fallback replay (fallback_models). Empty otherwise.
	FallbackFrom string `json:"fallback_from,omitempty"`
	// HookDecisions is the plugin decision trail for the whole request, in
	// order (route, then per-attempt request/response decisions). Empty when no
	// plugin was involved.
	HookDecisions []HookDecision `json:"hook_decisions,omitempty"`
}

// SetImageRelay installs the client used for the image endpoints, which need a
// longer response-header timeout than chat. nil keeps the single client.
func (s *Service) SetImageRelay(upstream Relay) { s.slowRelay = upstream }

// SetReasoningRelay installs the long-response-header client used for
// reasoning requests and channels with long timeout policies. nil = use relay.
func (s *Service) SetReasoningRelay(upstream Relay) { s.reasoningRelay = upstream }

// SetSlowHeaderThreshold records the default outbound response-header timeout.
// Request timeouts larger than this select the long-header client.
func (s *Service) SetSlowHeaderThreshold(d time.Duration) {
	if d <= 0 {
		d = 60 * time.Second
	}
	s.slowHeaderThreshold.Store(int64(d))
}

const defaultSlowHeaderThreshold = 60 * time.Second

// relayForAttempt picks the upstream client for one attempt. Image endpoints
// keep their dedicated client; reasoning requests and channels whose resolved
// first-byte/total timeout exceeds the default header timeout use the long
// response-header client so reasoning models are not cut off at 60s.
func (s *Service) relayForAttempt(req Request, timeouts AttemptTimeouts) Relay {
	if imageRelay := s.upstreamFor(req.OpenAIPath); imageRelay != s.relay {
		return imageRelay
	}
	if s.reasoningRelay != nil && s.needsSlowHeader(req, timeouts) {
		return s.reasoningRelay
	}
	return s.relay
}

func (s *Service) needsSlowHeader(req Request, timeouts AttemptTimeouts) bool {
	if isReasoningRequest(req.Body) {
		return true
	}
	threshold := time.Duration(s.slowHeaderThreshold.Load())
	if threshold <= 0 {
		threshold = defaultSlowHeaderThreshold
	}
	return timeouts.FirstByte > threshold || timeouts.Total > threshold
}

// responsesNativeMissTTL is how long a channel stays marked as lacking a native
// /v1/responses surface. Short enough that an upstream which adds one is noticed
// without operator action, long enough that the probe is a one-off rather than a
// per-request cost.
const responsesNativeMissTTL = 10 * time.Minute

// nativeResponsesUnsupported reports whether this channel is known to answer
// 404/405 for /v1/responses.
//
// The fallback for an OpenAI-family upstream is native-first: the upstream may
// well speak Responses natively, and native is lossless where the chat
// translation drops server-side tools and refuses stored conversations. But for
// a chat-only upstream that means every single request pays the probe — a
// production channel served 44/44 Responses requests by uploading the whole
// body to /v1/responses and getting a 404 first. Remembering the answer keeps
// both properties: native where it exists, no wasted round-trip where it does
// not.
func (s *Service) nativeResponsesUnsupported(channelID int64) bool {
	if channelID == 0 {
		return false
	}
	s.nativeResponsesMu.Lock()
	defer s.nativeResponsesMu.Unlock()
	learnedAt, ok := s.nativeResponsesMiss[channelID]
	if !ok {
		return false
	}
	if time.Since(learnedAt) > responsesNativeMissTTL {
		delete(s.nativeResponsesMiss, channelID)
		return false
	}
	return true
}

func (s *Service) markNativeResponsesUnsupported(channelID int64) {
	if channelID == 0 {
		return
	}
	s.nativeResponsesMu.Lock()
	defer s.nativeResponsesMu.Unlock()
	if s.nativeResponsesMiss == nil {
		s.nativeResponsesMiss = make(map[int64]time.Time)
	}
	s.nativeResponsesMiss[channelID] = time.Now()
}

// streamOnlyChannelTTL is how long a channel stays marked as speaking streaming
// only. Long enough that the rejection is not re-paid on every request, short
// enough that a channel whose upstream starts accepting non-streaming calls is
// noticed within one working session.
const streamOnlyChannelTTL = 30 * time.Minute

// streamOnlyChannel reports whether this channel already rejected a
// non-streaming chat request because it speaks streaming only.
func (s *Service) streamOnlyChannel(channelID int64) bool {
	if channelID == 0 {
		return false
	}
	s.streamOnlyMu.Lock()
	defer s.streamOnlyMu.Unlock()
	learnedAt, ok := s.streamOnlyChannels[channelID]
	if !ok {
		return false
	}
	if time.Since(learnedAt) > streamOnlyChannelTTL {
		delete(s.streamOnlyChannels, channelID)
		return false
	}
	return true
}

func (s *Service) markStreamOnlyChannel(channelID int64) {
	if channelID == 0 {
		return
	}
	s.streamOnlyMu.Lock()
	defer s.streamOnlyMu.Unlock()
	if s.streamOnlyChannels == nil {
		s.streamOnlyChannels = make(map[int64]time.Time)
	}
	if _, ok := s.streamOnlyChannels[channelID]; ok {
		return
	}
	s.streamOnlyChannels[channelID] = time.Now()
}

// upstreamFor picks the client for one request path. Only the image family
// switches: everything else keeps the tuned chat timeout.
func (s *Service) upstreamFor(openAIPath string) Relay {
	if s.slowRelay != nil && strings.HasPrefix(strings.Trim(openAIPath, "/"), "images/") {
		return s.slowRelay
	}
	return s.relay
}

func New(selector Selector, upstream Relay, db *store.DB, enc *crypto.Encrypter, retryTimes int, cooldown time.Duration) *Service {
	if retryTimes < 0 {
		retryTimes = 0
	}
	if cooldown < 0 {
		cooldown = 0
	}
	service := &Service{selector: selector, relay: upstream, db: db, enc: enc, now: time.Now}
	service.retryTimes.Store(int64(retryTimes))
	service.channelRetryTimes.Store(1)
	service.crossChannelFailoverEnabled.Store(true)
	service.faultProtectionEnabled.Store(true)
	service.cooldownNs.Store(int64(cooldown))
	service.slowHeaderThreshold.Store(int64(defaultSlowHeaderThreshold))
	service.gate = NewChannelGate()
	return service
}

// SetAutoDisableThreshold enables channel auto-disable after N consecutive
// member failures (0 disables).
func (s *Service) SetAutoDisableThreshold(n int) {
	s.autoDisableThreshold.Store(int64(n))
}

// SetFaultProtection controls fixed cooldown and channel auto-disable. Retry,
// cross-channel failover, and health reporting continue when it is disabled.
func (s *Service) SetFaultProtection(enabled bool) {
	s.faultProtectionEnabled.Store(enabled)
}

// SetStableFirstPromote configures the grayscale promotion threshold: after
// that many successful relay attempts on a stable-first channel (with no
// consecutive failures), the channel is promoted. 0 disables promotion.
func (s *Service) SetStableFirstPromote(n int) {
	s.grayPromoteRequests.Store(int64(n))
}

// SetWebhookNotifier installs the operational webhook notifier (nil disables).
func (s *Service) SetWebhookNotifier(notifier *webhook.Notifier) {
	s.notifier.Store(notifier)
}

// SetCredentialRefresher wires the 401 session-refresh hook (check-in
// service). Optional: without it, 401s follow the normal failover path.
func (s *Service) SetCredentialRefresher(refresher CredentialRefresher) {
	s.credentialRefresher = refresher
}

func (s *Service) SetConcurrencyAware(enabled bool, limit int) {
	s.concurrencyLimit.Store(int64(limit))
	s.concurrencyAware.Store(enabled && limit > 0)
	if enabled && limit > 0 {
		s.selector.SetConcurrencyAware(true, limit, s.Inflight)
	} else {
		s.selector.SetConcurrencyAware(false, 0, nil)
	}
}

// Inflight returns the number of relay attempts currently occupying a channel.
func (s *Service) Inflight(channelID int64) int {
	s.inflightMu.Lock()
	defer s.inflightMu.Unlock()
	return s.inflight[channelID]
}

// acquireChannel reserves one in-flight slot for the channel; releaseChannel
// returns it. The slot is held for the whole attempt sequence (keys + retries)
// so the guard sees real occupancy, not just first-pick volume.
func (s *Service) acquireChannel(channelID int64) {
	if !s.concurrencyAware.Load() {
		return
	}
	s.inflightMu.Lock()
	if s.inflight == nil {
		s.inflight = make(map[int64]int)
	}
	s.inflight[channelID]++
	s.inflightMu.Unlock()
}

func (s *Service) releaseChannel(channelID int64) {
	s.inflightMu.Lock()
	if n := s.inflight[channelID]; n > 1 {
		s.inflight[channelID] = n - 1
	} else {
		delete(s.inflight, channelID)
	}
	s.inflightMu.Unlock()
}

// SetSticky installs the sticky-session store (nil disables). The service
// binds successful relays to their session key and passes the key to the
// selector so affinity is honored on the next request.
func (s *Service) SetSticky(store *routing.StickyStore) {
	s.sticky.Store(store)
}

// SetCatalogPriceEstimate enables estimating cost from catalog reference
// prices for usage that has no explicit billing rule.
func (s *Service) SetCatalogPriceEstimate(enabled bool) {
	s.catalogPriceEstimate.Store(enabled)
}

// SetReasoningFirstByteMultiplier relaxes the default first-byte timeout for
// reasoning requests. Values <= 1 disable relaxation.
func (s *Service) SetReasoningFirstByteMultiplier(multiplier int) {
	if multiplier < 0 {
		multiplier = 0
	}
	s.reasoningFirstByteMultiplier.Store(int64(multiplier))
}

// SetLatencyAware enables latency-weighted routing and installs this service
// as the latency provider (smoothed per-channel latency in ms).
func (s *Service) SetLatencyAware(enabled bool) {
	s.latencyAware.Store(enabled)
}

// maxChannelModelStats bounds the (channel, model) tables that hold routing
// heuristics and upstream telemetry (error/latency EWMA, rate-limit snapshots).
// The model key is the client-supplied string whenever a route has no upstream
// mapping, so an authenticated client cycling through made-up model names would
// otherwise grow these tables for the life of the process. They only feed
// heuristic scores and operator-facing telemetry, so trimming them never changes
// which request succeeds — it only forgets stale samples.
const maxChannelModelStats = 4096

// trimChannelModelStats halves a (channel, model) keyed table once it exceeds
// maxChannelModelStats. Go randomizes map iteration order, so the dropped keys
// are an arbitrary sample instead of a hot spot. Callers must hold the mutex
// that guards the table.
func trimChannelModelStats[V any](table map[channelModel]V) {
	if len(table) <= maxChannelModelStats {
		return
	}
	for key := range table {
		if len(table) <= maxChannelModelStats/2 {
			break
		}
		delete(table, key)
	}
}

// ChannelErrorRate returns the EWMA failure propensity (0..1) for a channel on
// a model, false when no failure has been observed yet. Fresh channels score 0.
func (s *Service) ChannelErrorRate(channelID int64, model string) (float64, bool) {
	s.errorMu.Lock()
	defer s.errorMu.Unlock()
	value, ok := s.errorEMA[channelModel{channelID: channelID, model: model}]
	return value, ok
}

// observeError moves the channel's error EMA toward 1 for the model (alpha
// 0.5 — a single failure halves the channel's share on that model).
func (s *Service) observeError(channelID int64, model string) {
	if channelID <= 0 {
		return
	}
	key := channelModel{channelID: channelID, model: model}
	s.errorMu.Lock()
	defer s.errorMu.Unlock()
	if s.errorEMA == nil {
		s.errorEMA = make(map[channelModel]float64)
	}
	previous, ok := s.errorEMA[key]
	if !ok {
		s.errorEMA[key] = 0.5
		trimChannelModelStats(s.errorEMA)
		return
	}
	// EWMA toward 1: new = 0.5*1 + 0.5*previous.
	s.errorEMA[key] = 0.5 + 0.5*previous
}

// decayError moves the channel's error EMA toward 0 after a success (halving).
func (s *Service) decayError(channelID int64, model string) {
	if channelID <= 0 {
		return
	}
	key := channelModel{channelID: channelID, model: model}
	s.errorMu.Lock()
	defer s.errorMu.Unlock()
	previous, ok := s.errorEMA[key]
	if !ok || previous == 0 {
		return
	}
	s.errorEMA[key] = 0.5 * previous
}

// ChannelLatency returns the EWMA latency for a channel on a model, false if no
// sample exists yet.
func (s *Service) ChannelLatency(channelID int64, model string) (float64, bool) {
	s.latencyMu.Lock()
	defer s.latencyMu.Unlock()
	value, ok := s.latencyEMA[channelModel{channelID: channelID, model: model}]
	return value, ok
}

// observeLatency updates the per channel × model EWMA from a successful relay.
func (s *Service) observeLatency(channelID int64, model string, latencyMs int) {
	if channelID <= 0 || latencyMs < 0 {
		return
	}
	key := channelModel{channelID: channelID, model: model}
	s.latencyMu.Lock()
	defer s.latencyMu.Unlock()
	if s.latencyEMA == nil {
		s.latencyEMA = make(map[channelModel]float64)
	}
	previous, ok := s.latencyEMA[key]
	if !ok {
		s.latencyEMA[key] = float64(latencyMs)
		trimChannelModelStats(s.latencyEMA)
		return
	}
	// EWMA with alpha 0.2: new = 0.2*sample + 0.8*previous.
	s.latencyEMA[key] = 0.2*float64(latencyMs) + 0.8*previous
}

// SetAdapterRegistry installs the platform adapter registry used to resolve
// per-channel forward adapters (OpenAI passthrough, Anthropic, Gemini, …).
func (s *Service) SetAdapterRegistry(registry *adapters.Registry) {
	s.registry = registry
}

// LiveTraceObserver receives per-round callbacks so the admin live-trace
// console can show which channel each in-flight request is attacking, and how
// each finished round ended (the failover chain).
type LiveTraceObserver interface {
	Attempt(requestID string, round int, channel, protocol, keyName string)
	// RoundOutcome finalizes a round: ok reports whether the attempt
	// succeeded, category carries the failure class ("" on success).
	RoundOutcome(requestID string, round int, channel string, ok bool, category string)
}

// SetLiveTraceObserver installs the optional observer (nil disables).
func (s *Service) SetLiveTraceObserver(observer LiveTraceObserver) {
	s.liveTraceObserver.Store(&observer)
}

// resolveForward returns the forward adapter for a channel, falling back to
// the OpenAI passthrough adapter when no registry is installed.
func (s *Service) resolveForward(channel domain.Channel) adapters.ForwardAdapter {
	platform := ""
	if channel.SiteID != nil {
		if site, err := s.db.Site.GetByID(*channel.SiteID); err == nil && site != nil {
			platform = site.Platform
		}
	}
	if s.registry != nil {
		return s.registry.ResolveForward(channel.TypeHint, platform)
	}
	return adapters.OpenAIPassthroughAdapter{}
}

// SetRetryPolicy hot-updates cross-channel retry count and cool-down base.
func (s *Service) SetRetryPolicy(retryTimes int, cooldown time.Duration) {
	if retryTimes < 0 {
		retryTimes = 0
	}
	if cooldown < 0 {
		cooldown = 0
	}
	s.retryTimes.Store(int64(retryTimes))
	s.cooldownNs.Store(int64(cooldown))
}

// SetCrossChannelFailoverEnabled hot-applies whether a request may move to a
// different channel after the first channel fails. The retry_times value is
// retained while disabled, so re-enabling restores the configured behavior.
func (s *Service) SetCrossChannelFailoverEnabled(enabled bool) {
	s.crossChannelFailoverEnabled.Store(enabled)
}

// SetImagesFailoverEnabled hot-applies the opt-in escape hatch for image
// failover. Off by default: with it on, only a failure that provably happened
// before the upstream accepted the generation is replayed on another key or
// channel (see imageFailureMayReplay), because a replayed image generation the
// first upstream already billed is money the operator cannot get back or even
// discover afterwards.
func (s *Service) SetImagesFailoverEnabled(enabled bool) {
	s.imagesFailoverEnabled.Store(enabled)
}

// SetImagesFailoverIncludeAmbiguous widens image failover to 5xx answers other
// than 504. It is the console's warned tier: a 500/502 may arrive after the
// upstream already generated — and charged — the picture, so replaying it can
// buy a second image and a second bill. Meaningless while image failover is
// off, which is why the console only offers it as a sub-option.
func (s *Service) SetImagesFailoverIncludeAmbiguous(enabled bool) {
	s.imagesFailoverIncludeAmbiguous.Store(enabled)
}

// ImagesFailoverIncludeAmbiguous reports the tier in effect for the next image
// request.
func (s *Service) ImagesFailoverIncludeAmbiguous() bool {
	return s.imagesFailoverIncludeAmbiguous.Load()
}

// SetImagesFailoverIncludeUncertain opens the last gate: a 504, a transport
// timeout, a stream that broke mid-flight or an empty 2xx may all mean the
// upstream already produced (and billed) the picture. Replaying them is
// therefore "try again and possibly pay twice", not "recover a refused
// request". It exists because an operator may legitimately prefer a usable
// image to a dead request every time — but the console makes them say so out
// loud. Meaningless while image failover is off.
func (s *Service) SetImagesFailoverIncludeUncertain(enabled bool) {
	s.imagesFailoverIncludeUncertain.Store(enabled)
}

// ImagesFailoverIncludeUncertain reports whether the blunt tier is on.
func (s *Service) ImagesFailoverIncludeUncertain() bool {
	return s.imagesFailoverIncludeUncertain.Load()
}

// ImagesFailoverEnabled reports the flag the next image request will read. It
// exists so a runtime-settings save can be proven to have reached the proxy
// instead of only the database.
func (s *Service) ImagesFailoverEnabled() bool {
	return s.imagesFailoverEnabled.Load()
}

// SetChannelRetryTimes hot-updates how many times the same upstream key is
// re-sent after a retryable failure before moving to the next key/channel.
// Network (transport) errors fail fast after these retries instead of fanning
// out across every channel. 0 = no same-key re-send.
func (s *Service) SetChannelRetryTimes(times int) {
	if times < 0 {
		times = 0
	}
	s.channelRetryTimes.Store(int64(times))
}

// SetExhaustChannelFailover hot-applies the exhausted candidate walk. When
// enabled, a retry-safe cross-channel relay excludes only the failed member
// (channel x real model) after most failures and keeps walking every remaining
// candidate — other models on the same site included — until one succeeds, the
// pool is empty, the client leaves, or the optional wall-clock budget runs out
// (0 = no extra cap). Off keeps the retry_times contract untouched.
func (s *Service) SetExhaustChannelFailover(enabled bool, budget time.Duration) {
	s.exhaustChannelFailoverEnabled.Store(enabled)
	if budget < 0 {
		budget = 0
	}
	s.failoverBudgetNs.Store(int64(budget))
}

// ExhaustChannelFailoverEnabled reports whether the exhausted candidate walk is
// currently armed. Used by the settings surface and its tests.
func (s *Service) ExhaustChannelFailoverEnabled() bool {
	return s.exhaustChannelFailoverEnabled.Load()
}

// FailoverBudget returns the wall-clock budget for one exhausted walk (0 = no
// extra cap).
func (s *Service) FailoverBudget() time.Duration {
	return time.Duration(s.failoverBudgetNs.Load())
}
