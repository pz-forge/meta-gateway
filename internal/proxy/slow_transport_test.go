package proxy

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/relay"
)

func slowTimeoutResult() *relay.Result {
	return &relay.Result{
		Err:       fmt.Errorf("relay: do: Post \"https://high.example/v1/chat/completions\": http2: timeout awaiting response headers"),
		LatencyMs: 180000,
	}
}

func TestSlowTransportTimeoutCoolsOnFirstHit(t *testing.T) {
	// Production evidence: a channel member whose requests sat on the slow
	// header timeout for 180s used to walk away penalty-free on the first
	// failure (jitter exemption), so the next request started 4-6s later went
	// straight back to the same member and burned another 180s. A timeout is
	// not a connection blip: it must cool the member from the first hit.
	upstream := &queuedRelay{results: []*relay.Result{
		slowTimeoutResult(), slowTimeoutResult(), slowTimeoutResult(), slowTimeoutResult(),
		slowTimeoutResult(), slowTimeoutResult(), slowTimeoutResult(), slowTimeoutResult(),
		slowTimeoutResult(), slowTimeoutResult(), slowTimeoutResult(), slowTimeoutResult(),
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)

	result := service.ChatCompletions(context.Background(), Request{RequestID: "req-slow-timeout", Model: "model", Body: []byte(`{}`)})
	if result.Body != nil {
		_ = result.Body.Close()
	}
	if result.Err == nil {
		t.Fatalf("expected transport error, got %+v", result)
	}
	high, _ := db.RouteMember.GetByID(highMember)
	low, _ := db.RouteMember.GetByID(lowMember)
	if high.CooldownUntil == nil || low.CooldownUntil == nil {
		t.Fatalf("slow transport timeout must cool both members on first hit: high=%+v low=%+v", high, low)
	}
	wantUntil := service.now().Add(time.Minute)
	if !high.CooldownUntil.Equal(wantUntil) || !low.CooldownUntil.Equal(wantUntil) {
		t.Fatalf("first-hit cooldown = high %v low %v, want %v", high.CooldownUntil, low.CooldownUntil, wantUntil)
	}

	// After the base cooldown expires, a second slow timeout on the same
	// member doubles the window instead of resetting to the base minute.
	base := service.now()
	service.now = func() time.Time { return base.Add(2 * time.Minute) }
	result = service.ChatCompletions(context.Background(), Request{RequestID: "req-slow-timeout-2", Model: "model", Body: []byte(`{}`)})
	if result.Body != nil {
		_ = result.Body.Close()
	}
	if result.Err == nil {
		t.Fatalf("expected second transport error, got %+v", result)
	}
	high, _ = db.RouteMember.GetByID(highMember)
	low, _ = db.RouteMember.GetByID(lowMember)
	// One or more consecutive slow failures in the second request: the
	// window must have escalated past the base minute (2m for one hit,
	// more if the walk resent).
	minWant := base.Add(2*time.Minute + 2*time.Minute)
	if high.CooldownUntil.Before(minWant) || low.CooldownUntil.Before(minWant) {
		t.Fatalf("escalated cooldown = high %v low %v, want >= %v", high.CooldownUntil, low.CooldownUntil, minWant)
	}
}

func TestSlowTransportPenaltyEscalatesAndFastPathStaysExempt(t *testing.T) {
	upstream := &queuedRelay{}
	service, _, _, _ := setupProxy(t, upstream)
	base := time.Minute

	// Fast transport failures keep the jitter exemption: first hit is free,
	// a repeat in the same streak pays the base cooldown.
	if got := service.transportPenalty(9, base); got != 0 {
		t.Fatalf("fast first transport failure penalty = %v, want 0", got)
	}
	service.observeTransportFailure(9)
	if got := service.transportPenalty(9, base); got != base {
		t.Fatalf("fast repeat transport failure penalty = %v, want %v", got, base)
	}

	// Slow transport timeouts cool from the first hit and double on each
	// further consecutive slow failure, capped at slowTransportMaxCooldown.
	want := []time.Duration{
		base, 2 * base, 4 * base, 8 * base, 16 * base,
		slowTransportMaxCooldown, slowTransportMaxCooldown, slowTransportMaxCooldown,
	}
	for i, w := range want {
		if got := service.slowTransportPenalty(7, base); got != w {
			t.Fatalf("slow penalty with %d prior fails = %v, want %v", i, got, w)
		}
		service.observeSlowTransportFailure(7)
	}
	// Clearing the member's health resets the streak, so the next slow
	// failure is back at base.
	service.resetSlowTransportFails(7)
	if got := service.slowTransportPenalty(7, base); got != base {
		t.Fatalf("slow penalty after reset = %v, want %v", got, base)
	}
	// No cooldown configured (base <= 0) stays a no-op.
	if got := service.slowTransportPenalty(7, 0); got != 0 {
		t.Fatalf("slow penalty with zero base = %v, want 0", got)
	}
}

func TestIsSlowTransportResult(t *testing.T) {
	cases := []struct {
		name   string
		result *relay.Result
		want   bool
	}{
		{"nil", nil, false},
		{"fast refusal", &relay.Result{Err: fmt.Errorf("connection refused"), LatencyMs: 134}, false},
		{"under threshold", &relay.Result{Err: fmt.Errorf("timeout"), LatencyMs: 29999}, false},
		{"at threshold", &relay.Result{Err: fmt.Errorf("timeout"), LatencyMs: 30000}, true},
		{"slow header timeout", &relay.Result{Err: fmt.Errorf("timeout"), LatencyMs: 180000}, true},
		{"no latency recorded", &relay.Result{Err: fmt.Errorf("dial")}, false},
	}
	for _, tc := range cases {
		if got := isSlowTransportResult(tc.result); got != tc.want {
			t.Fatalf("%s: isSlowTransportResult = %v, want %v", tc.name, got, tc.want)
		}
	}
}
