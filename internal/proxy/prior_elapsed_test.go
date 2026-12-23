package proxy

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/relay"
)

// total_ms is documented as the full client-visible duration. A failover
// request's final attempt only sees its own latency, so the walk has to carry
// how long the client already waited on earlier failed attempts into the
// attempt meta. Production example: attempt 1/2 were 502 + 125s 524, attempt 3
// answered in 25s -> total_ms read 114683 instead of the ~240s the client
// actually waited.
func TestFailoverMetaCarriesPriorElapsedForTotalMs(t *testing.T) {
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	upstream := &steppingRelay{results: []*relay.Result{
		response(http.StatusBadGateway, `{"error":{"message":"bad gateway"}}`),
		response(http.StatusOK, `{"ok":true}`),
	}, clock: &now, step: 125 * time.Second}
	service, db, highID, lowID := setupProxy(t, upstream)
	service.now = func() time.Time { return now }
	exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	service.SetRetryPolicy(0, time.Minute)
	service.SetCrossChannelFailoverEnabled(true)
	service.SetExhaustChannelFailover(true, 0)

	result, meta := service.ForwardWithMeta(context.Background(), Request{
		RequestID: "prior-elapsed", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	if result.Body != nil {
		_ = result.Body.Close()
	}
	if meta == nil {
		t.Fatal("meta is nil")
	}
	if got, want := meta.PriorElapsedMs, int((125 * time.Second).Milliseconds()); got < want {
		t.Fatalf("PriorElapsedMs = %d, want >= %d (time spent on the failed first attempt)", got, want)
	}
}
