package proxy

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/relay"
)

// hookRelay lets a test run side effects (e.g. simulate a concurrent failover
// rebind) while a relayed request is in flight, i.e. between channel selection
// and the success bookkeeping.
type hookRelay struct {
	inner   *queuedRelay
	onCall  func(callIndex int)
	callIdx int
}

func (r *hookRelay) ChatCompletionsContext(ctx context.Context, upstreamURL, key string, body []byte, stream bool) *relay.Result {
	r.callIdx++
	if r.onCall != nil {
		r.onCall(r.callIdx)
	}
	return r.inner.ChatCompletionsContext(ctx, upstreamURL, key, body, stream)
}

func (r *hookRelay) ForwardWithHeaders(ctx context.Context, _, upstreamURL string, _ http.Header, body []byte) *relay.Result {
	return r.ChatCompletionsContext(ctx, upstreamURL, "", body, false)
}

func (r *hookRelay) ForwardContext(ctx context.Context, _, upstreamURL, key string, body []byte) *relay.Result {
	return r.ChatCompletionsContext(ctx, upstreamURL, key, body, false)
}

// TestStickyLateSuccessDoesNotStealReboundSession is the v4.37.0 guard: a
// request that hit channel A at selection time, but whose session was rebound to
// channel B while the request was in flight (a concurrent failover), must NOT
// pull the binding back to A when its late success lands — only Bind (miss or
// failover) may create a binding.
func TestStickyLateSuccessDoesNotStealReboundSession(t *testing.T) {
	upstream := &hookRelay{inner: &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, `{"ok":true}`),
	}}}
	service, sticky, now := setupStickyProxy(t, upstream)

	// Bind the session to channel A (id 1) up front so the request is a hit on A.
	sticky.Bind("sess-1", 1, now)
	// While the request is in flight (after A was selected), a concurrent failover
	// rebinds the session to channel B (id 2).
	upstream.onCall = func(idx int) {
		if idx == 1 {
			sticky.Bind("sess-1", 2, now)
		}
	}

	res := service.ChatCompletions(context.Background(), Request{RequestID: "r1", Model: "model", Body: []byte(`{"model":"model"}`), SessionKey: "sess-1"})
	defer res.Body.Close()
	if res.Err != nil || res.StatusCode != http.StatusOK {
		t.Fatalf("request failed: %+v", res)
	}
	if len(upstream.inner.calls) != 1 || !strings.Contains(upstream.inner.calls[0], "a.example") {
		t.Fatalf("request must be served on a.example (the selection-time hit), got %#v", upstream.inner.calls)
	}
	// The late success on A must not overwrite the concurrent rebind to B.
	if id, ok := sticky.Lookup("sess-1", now); !ok || id != 2 {
		t.Fatalf("late success must not steal the binding back, want channel 2, got id=%d ok=%v", id, ok)
	}
	// Two binds: the fixture bind to A and the in-flight rebind to B. The failed
	// (rejected) Refresh must not add a third. One hit for the request on A.
	if stats := sticky.Stats(); stats.Binds != 2 || stats.Hits != 1 {
		t.Fatalf("expected 2 binds (fixture + rebind, no refresh) and 1 hit, got %+v", stats)
	}
}
