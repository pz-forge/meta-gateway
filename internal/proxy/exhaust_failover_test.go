package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
)

const (
	exHighURL = "https://high.example/v1/chat/completions"
	exLowURL  = "https://low.example/v1/chat/completions"
)

// exAddMember registers an extra route member on an existing channel.
func exAddMember(t *testing.T, db *store.DB, routeID, channelID int64, priority int, real string) int64 {
	t.Helper()
	id, err := db.RouteMember.Create(&domain.RouteMember{
		RouteID: routeID, ChannelID: channelID, Priority: priority, Weight: 100, Enabled: true,
		MappingJSON: `{"real":"` + real + `"}`,
	})
	if err != nil {
		t.Fatalf("create member: %v", err)
	}
	return id
}

// exConfigureMembers rewrites the setupProxy members to explicit real models
// and priorities, keeping the high/low channel pair.
func exConfigureMembers(t *testing.T, db *store.DB, highID, lowID int64, highPrio, lowPrio int, highReal, lowReal string) (int64, int64) {
	t.Helper()
	high, err := db.RouteMember.GetByID(highID)
	if err != nil {
		t.Fatal(err)
	}
	high.Priority = highPrio
	high.MappingJSON = `{"real":"` + highReal + `"}`
	if err := db.RouteMember.Update(high); err != nil {
		t.Fatal(err)
	}
	low, err := db.RouteMember.GetByID(lowID)
	if err != nil {
		t.Fatal(err)
	}
	low.Priority = lowPrio
	low.MappingJSON = `{"real":"` + lowReal + `"}`
	if err := db.RouteMember.Update(low); err != nil {
		t.Fatal(err)
	}
	return high.RouteID, high.ChannelID
}

func exBodyModel(t *testing.T, body []byte) string {
	t.Helper()
	var parsed struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("upstream body is not JSON: %v (%s)", err, body)
	}
	return parsed.Model
}

// steppingRelay pops queued results like queuedRelay and advances a shared
// clock on every call so the wall-clock budget can be exercised without sleeps.
type steppingRelay struct {
	results []*relay.Result
	calls   []string
	bodies  [][]byte
	clock   *time.Time
	step    time.Duration
}

func (r *steppingRelay) ChatCompletionsContext(_ context.Context, upstreamURL, _ string, _ []byte, _ bool) *relay.Result {
	r.calls = append(r.calls, upstreamURL)
	if r.clock != nil {
		*r.clock = r.clock.Add(r.step)
	}
	result := r.results[0]
	r.results = r.results[1:]
	return result
}

func (r *steppingRelay) ForwardWithHeaders(_ context.Context, _, upstreamURL string, _ http.Header, body []byte) *relay.Result {
	r.bodies = append(r.bodies, append([]byte(nil), body...))
	return r.ChatCompletionsContext(context.Background(), upstreamURL, "", nil, false)
}

func (r *steppingRelay) ForwardContext(_ context.Context, _, upstreamURL, _ string, _ []byte) *relay.Result {
	return r.ChatCompletionsContext(context.Background(), upstreamURL, "", nil, false)
}

// The exhausted walk ignores retry_times entirely: with retry_times=0, a
// failing variant on the high channel retires only that member, the sibling
// variant on the same site is tried next, and only then the other site.
func TestExhaustFailoverWalksSiblingVariantsBeforeOtherSite(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusServiceUnavailable, `{"error":{"message":"busy"}}`),
		response(http.StatusTooManyRequests, `{"error":{"message":"slow down"}}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highID, lowID := setupProxy(t, upstream)
	routeID, highChannel := exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	exAddMember(t, db, routeID, highChannel, 40, "model-a2")
	service.SetRetryPolicy(0, time.Minute)
	service.SetCrossChannelFailoverEnabled(true)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "exhaust-walk", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 3 {
		t.Fatalf("calls = %d, want 3: %#v", len(upstream.calls), upstream.calls)
	}
	if upstream.calls[0] != exHighURL || upstream.calls[1] != exHighURL || upstream.calls[2] != exLowURL {
		t.Fatalf("unexpected call order: %#v", upstream.calls)
	}
	wantModels := []string{"model-a", "model-a2", "model-b"}
	for i, want := range wantModels {
		if got := exBodyModel(t, upstream.bodies[i]); got != want {
			t.Fatalf("call %d model = %q, want %q", i, got, want)
		}
	}
}

// With the switch off (default), retry_times=0 still means one attempt: the
// exhausted walk must not change the shipped contract.
func TestExhaustFailoverOffKeepsRetryTimesContract(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusServiceUnavailable, `{"error":{"message":"busy"}}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highID, lowID := setupProxy(t, upstream)
	exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	service.SetRetryPolicy(0, time.Minute)
	service.SetChannelRetryTimes(0)
	service.SetExhaustChannelFailover(false, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "exhaust-off", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 1 {
		t.Fatalf("calls = %d, want 1: %#v", len(upstream.calls), upstream.calls)
	}
}

// A dial failure means the whole site is unreachable: the exhausted walk must
// skip the sibling variant on that channel and move straight to the other site.
func TestExhaustFailoverSkipsWholeSiteOnDialFailure(t *testing.T) {
	dialErr := &url.Error{Op: "Post", URL: "https://high.example/v1/chat/completions", Err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}}
	upstream := &queuedRelay{results: []*relay.Result{
		{Err: dialErr},
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highID, lowID := setupProxy(t, upstream)
	routeID, highChannel := exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	exAddMember(t, db, routeID, highChannel, 40, "model-a2")
	service.SetRetryPolicy(0, time.Minute)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "exhaust-dial", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 2 || upstream.calls[0] != exHighURL || upstream.calls[1] != exLowURL {
		t.Fatalf("dial failure should skip the whole high channel: %#v", upstream.calls)
	}
	if got := exBodyModel(t, upstream.bodies[1]); got != "model-b" {
		t.Fatalf("second call model = %q, want model-b", got)
	}
}

// A transport timeout after the request went out is this variant's problem:
// the sibling model on the same site is tried before moving to another site.
func TestExhaustFailoverRetiresOnlyMemberOnTransportTimeout(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		{Err: context.DeadlineExceeded},
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highID, lowID := setupProxy(t, upstream)
	routeID, highChannel := exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	exAddMember(t, db, routeID, highChannel, 40, "model-a2")
	service.SetRetryPolicy(0, time.Minute)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "exhaust-timeout", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 2 || upstream.calls[1] != exHighURL {
		t.Fatalf("timeout should stay member-scoped on the same site: %#v", upstream.calls)
	}
	if got := exBodyModel(t, upstream.bodies[1]); got != "model-a2" {
		t.Fatalf("second call model = %q, want model-a2", got)
	}
}

// Request-shaped 4xx (400/413/415/422) moves to the next candidate but must
// not cool the member down: the request, not the channel, was the problem.
func TestExhaustFailoverRequestShaped4xxDoesNotCoolMember(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusBadRequest, `{"error":{"message":"bad request"}}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highID, lowID := setupProxy(t, upstream)
	routeID, highChannel := exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	exAddMember(t, db, routeID, highChannel, 40, "model-a2")
	service.SetRetryPolicy(0, time.Minute)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "exhaust-400", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 2 {
		t.Fatalf("calls = %d, want 2: %#v", len(upstream.calls), upstream.calls)
	}
	high, err := db.RouteMember.GetByID(highID)
	if err != nil {
		t.Fatal(err)
	}
	if high.CooldownUntil != nil || high.FailCount != 0 {
		t.Fatalf("request-shaped 400 must not cool the member: %+v", high)
	}
}

// One request walking several failing variants on the same channel must only
// advance the channel-level failure tally once, or a single bad request could
// trip the auto-disable threshold.
func TestExhaustFailoverCountsChannelFailureOncePerRequest(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusServiceUnavailable, `{"error":{"message":"busy"}}`),
		response(http.StatusServiceUnavailable, `{"error":{"message":"busy"}}`),
		response(http.StatusServiceUnavailable, `{"error":{"message":"busy"}}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highID, lowID := setupProxy(t, upstream)
	routeID, highChannel := exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	exAddMember(t, db, routeID, highChannel, 40, "model-a2")
	exAddMember(t, db, routeID, highChannel, 35, "model-a3")
	service.SetRetryPolicy(0, time.Minute)
	service.SetAutoDisableThreshold(2)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "exhaust-tally", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 4 {
		t.Fatalf("calls = %d, want 4: %#v", len(upstream.calls), upstream.calls)
	}
	ch, err := db.Channel.GetByID(highChannel)
	if err != nil {
		t.Fatal(err)
	}
	if ch.Status != domain.StatusEnabled {
		t.Fatalf("one request must not auto-disable the channel: status=%s", ch.Status)
	}
}

// A route can list the same (channel, real model) through two members; the
// second copy is not a new candidate and must not be sent again.
func TestExhaustFailoverDedupsSameChannelSameRealModel(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusServiceUnavailable, `{"error":{"message":"busy"}}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highID, lowID := setupProxy(t, upstream)
	routeID, highChannel := exConfigureMembers(t, db, highID, lowID, 60, 30, "model-a", "model-b")
	exAddMember(t, db, routeID, highChannel, 55, "model-a")
	service.SetRetryPolicy(0, time.Minute)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "exhaust-dedup", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 2 || upstream.calls[1] != exLowURL {
		t.Fatalf("duplicate model-a should be skipped: %#v", upstream.calls)
	}
	if got := exBodyModel(t, upstream.bodies[1]); got != "model-b" {
		t.Fatalf("second call model = %q, want model-b", got)
	}
}

// The optional budget is a soft cap checked between candidates: once it is
// spent the walk stops and returns the last upstream failure instead of
// starting another candidate.
func TestExhaustFailoverBudgetStopsTheWalkBetweenCandidates(t *testing.T) {
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	upstream := &steppingRelay{results: []*relay.Result{
		response(http.StatusServiceUnavailable, `{"error":{"message":"busy"}}`),
		response(http.StatusOK, `{"ok":true}`),
	}, clock: &now, step: 11 * time.Second}
	service, db, highID, lowID := setupProxy(t, upstream)
	service.now = func() time.Time { return now }
	exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	service.SetRetryPolicy(0, time.Minute)
	service.SetExhaustChannelFailover(true, 10*time.Second)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "exhaust-budget", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("budget should stop the walk and return the last failure: %+v", result)
	}
	defer func() {
		if result.Body != nil {
			_ = result.Body.Close()
		}
	}()
	if len(upstream.calls) != 1 {
		t.Fatalf("calls = %d, want 1: %#v", len(upstream.calls), upstream.calls)
	}
}

// A 200 SSE stream that opens with an error frame before any content has
// reached the client is a candidate failure, not a response: the walked
// candidate is retired and the next one answers.
func TestExhaustFailoverStreamErrorFrameBeforeContentFailsOver(t *testing.T) {
	errFrame := "data: {\"error\":{\"message\":\"upstream overloaded\",\"type\":\"rate_limit_error\",\"code\":\"rate_limit_exceeded\"}}\n\n"
	okStream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, errFrame),
		response(http.StatusOK, okStream),
	}}
	service, db, highID, lowID := setupProxy(t, upstream)
	routeID, highChannel := exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	exAddMember(t, db, routeID, highChannel, 40, "model-a2")
	service.SetRetryPolicy(0, time.Minute)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "exhaust-sse-error", Model: "model",
		Body: []byte(`{"model":"model","stream":true}`), Stream: true,
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 2 || upstream.calls[1] != exHighURL {
		t.Fatalf("stream error frame should fail over to the sibling variant: %#v", upstream.calls)
	}
	if got := exBodyModel(t, upstream.bodies[1]); got != "model-a2" {
		t.Fatalf("second call model = %q, want model-a2", got)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != okStream {
		t.Fatalf("client body = %q, want %q", body, okStream)
	}
}

func TestFirstFrameStreamError(t *testing.T) {
	cases := []struct {
		name      string
		prefix    string
		wantOK    bool
		wantCode  int
		wantMsgIn string
	}{
		{
			name:      "rate limit error frame",
			prefix:    "data: {\"error\":{\"message\":\"slow down\",\"type\":\"rate_limit_error\"}}\n\n",
			wantOK:    true,
			wantCode:  http.StatusTooManyRequests,
			wantMsgIn: "slow down",
		},
		{
			name:      "role header then error frame",
			prefix:    "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\ndata: {\"error\":{\"message\":\"boom\",\"status\":503}}\n\n",
			wantOK:    true,
			wantCode:  http.StatusServiceUnavailable,
			wantMsgIn: "boom",
		},
		{
			name:   "real content first",
			prefix: "data: {\"choices\":[{\"delta\":{\"content\":\"he\"}}]}\n\n",
		},
		{
			name:   "content followed by error stays a response",
			prefix: "data: {\"choices\":[{\"delta\":{\"content\":\"he\"}}]}\n\ndata: {\"error\":{\"message\":\"late\"}}\n\n",
		},
		{
			name:   "anthropic style event without choices",
			prefix: "data: {\"type\":\"message_start\"}\n\n",
		},
		{
			name:   "non json payload",
			prefix: "data: not-json\n\n",
		},
		{
			name:   "role only frame alone is not an error",
			prefix: "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n",
		},
		{
			name:      "nested error object",
			prefix:    "data: {\"error\":{\"message\":\"overloaded\",\"code\":\"503\"}}\n\n",
			wantOK:    true,
			wantCode:  http.StatusServiceUnavailable,
			wantMsgIn: "overloaded",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := firstFrameStreamError([]byte(tc.prefix))
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v (frame=%+v)", ok, tc.wantOK, got)
			}
			if !tc.wantOK {
				return
			}
			if got.Status != tc.wantCode {
				t.Fatalf("status = %d, want %d", got.Status, tc.wantCode)
			}
			if tc.wantMsgIn != "" && !strings.Contains(got.Message, tc.wantMsgIn) {
				t.Fatalf("message = %q, want it to contain %q", got.Message, tc.wantMsgIn)
			}
		})
	}
}
