package proxy

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/relay"
)

// A 200 SSE stream that opens with an error frame wrapping an upstream
// account-level error (new-api relays ship quota_exceeded as an HTTP-200
// stream error frame whose message says "upstream HTTP 429: {...quota_exceeded...}")
// must cool the whole channel with the long account cooldown, exactly like the
// same error delivered as a plain HTTP 403/429 response. Before this fix the
// frame fell into the generic stream_error_frame bucket: only the hit member
// got a short cooldown, so the next candidate inside the same request (and
// later requests) kept hitting the dead account.
func TestStreamErrorFrameAccountErrorCoolsWholeChannel(t *testing.T) {
	// A permanent verdict, not a balance shortfall: a shortfall only condemns
	// the priced row (see TestQuotaShortfallRetiresOnlyTheFailingMember).
	errFrame := "data: " + `{"error":{"message":"upstream HTTP 403: {\"error\":{\"message\":\"您已被封禁\",\"code\":\"user_relay_banned\"}}","type":"upstream_error","code":403,"status":403}}` + "\n\n"
	okStream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, errFrame),
		response(http.StatusOK, okStream),
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)
	high, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-stream-frame-account-error",
		Model:     "model",
		Body:      []byte(`{"model":"model","stream":true}`),
		Stream:    true,
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 2 {
		t.Fatalf("calls = %d, want 2 (no same-key retry on account_error)", len(upstream.calls))
	}

	fixedNow := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	wantUntil := fixedNow.Add(accountErrorCooldown)
	hit, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}
	if hit.CooldownUntil == nil || !hit.CooldownUntil.Equal(wantUntil) {
		t.Fatalf("hit member cooldown = %v, want %v", hit.CooldownUntil, wantUntil)
	}
	if hit.LastError != "account_error" {
		t.Fatalf("hit member last_error = %q, want account_error", hit.LastError)
	}
	low, err := db.RouteMember.GetByID(lowMember)
	if err != nil {
		t.Fatal(err)
	}
	if low.CooldownUntil != nil {
		t.Fatalf("low member should not be cooled, got %v", low.CooldownUntil)
	}
	ch, err := db.Channel.GetByID(high.ChannelID)
	if err != nil {
		t.Fatal(err)
	}
	if ch.ConsecutiveFailures != 0 {
		t.Fatalf("consecutive_failures = %d, want 0", ch.ConsecutiveFailures)
	}
}

// A 429 stream error frame that is not account-level but carries a retry hint
// ("retry after 5 minutes") must apply that hint as the cooldown floor, the
// same way a plain HTTP 429 body does. Before this fix the hint parser only ran
// when result.Err was nil, so stream error frames always used the default
// short cooldown.
func TestStreamErrorFrameRateLimitHintSetsCooldown(t *testing.T) {
	errFrame := "data: {\"error\":{\"message\":\"rate limited, retry after 5 minutes\",\"type\":\"rate_limit_error\",\"code\":\"rate_limit_exceeded\"}}\n\n"
	okStream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, errFrame),
		response(http.StatusOK, errFrame),
		response(http.StatusOK, okStream),
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-stream-frame-retry-hint",
		Model:     "model",
		Body:      []byte(`{"model":"model","stream":true}`),
		Stream:    true,
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 3 {
		t.Fatalf("calls = %d, want 3 (same-key retry then failover)", len(upstream.calls))
	}

	fixedNow := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	wantUntil := fixedNow.Add(5 * time.Minute)
	hit, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}
	if hit.CooldownUntil == nil || !hit.CooldownUntil.Equal(wantUntil) {
		t.Fatalf("hit member cooldown = %v, want %v", hit.CooldownUntil, wantUntil)
	}
	if hit.LastError != "stream_error_frame" {
		t.Fatalf("hit member last_error = %q, want stream_error_frame", hit.LastError)
	}
	low, err := db.RouteMember.GetByID(lowMember)
	if err != nil {
		t.Fatal(err)
	}
	if low.CooldownUntil != nil {
		t.Fatalf("low member should not be cooled, got %v", low.CooldownUntil)
	}
}
