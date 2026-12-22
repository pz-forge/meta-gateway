package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/relay"
)

func slowGatewayTimeoutResult() *relay.Result {
	return &relay.Result{
		StatusCode: http.StatusGatewayTimeout,
		Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"gateway timeout"}}`)),
		Header:     make(http.Header),
		LatencyMs:  125000,
	}
}

func gwTimeoutResult(status, latencyMs int) *relay.Result {
	return &relay.Result{
		StatusCode: status,
		Body:       io.NopCloser(strings.NewReader(`{}`)),
		Header:     make(http.Header),
		LatencyMs:  latencyMs,
	}
}

func TestSlowGatewayTimeoutCoolsOnFirstHit(t *testing.T) {
	// Production evidence: channel 32 member 1367 answered 524 only after the
	// origin had sat on the whole attempt window (~125s). The old path walked
	// away with the bare retry-after cooldown, so the next request 3 minutes
	// later went straight back to the same member and paid the window again.
	// A slow gateway timeout is the same cost as a slow transport timeout: it
	// must cool the member from the first hit and escalate on repeats.
	upstream := &queuedRelay{results: []*relay.Result{
		slowGatewayTimeoutResult(), slowGatewayTimeoutResult(), slowGatewayTimeoutResult(), slowGatewayTimeoutResult(),
		slowGatewayTimeoutResult(), slowGatewayTimeoutResult(), slowGatewayTimeoutResult(), slowGatewayTimeoutResult(),
		slowGatewayTimeoutResult(), slowGatewayTimeoutResult(), slowGatewayTimeoutResult(), slowGatewayTimeoutResult(),
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)

	result := service.ChatCompletions(context.Background(), Request{RequestID: "req-slow-gw-timeout", Model: "model", Body: []byte(`{}`)})
	if result.Body != nil {
		_ = result.Body.Close()
	}
	high, _ := db.RouteMember.GetByID(highMember)
	low, _ := db.RouteMember.GetByID(lowMember)
	if high.CooldownUntil == nil || low.CooldownUntil == nil {
		t.Fatalf("slow gateway timeout must cool both members on first hit: high=%+v low=%+v", high, low)
	}
	wantUntil := service.now().Add(time.Minute)
	if high.CooldownUntil.Before(wantUntil) || low.CooldownUntil.Before(wantUntil) {
		t.Fatalf("first-hit cooldown = high %v low %v, want >= %v", high.CooldownUntil, low.CooldownUntil, wantUntil)
	}

	// After the base cooldown expires, a second slow gateway timeout on the
	// same member doubles the window instead of resetting to the base minute.
	base := service.now()
	service.now = func() time.Time { return base.Add(2 * time.Minute) }
	upstream.results = append(upstream.results,
		slowGatewayTimeoutResult(), slowGatewayTimeoutResult(), slowGatewayTimeoutResult(), slowGatewayTimeoutResult(),
	)
	result = service.ChatCompletions(context.Background(), Request{RequestID: "req-slow-gw-timeout-2", Model: "model", Body: []byte(`{}`)})
	if result.Body != nil {
		_ = result.Body.Close()
	}
	high, _ = db.RouteMember.GetByID(highMember)
	low, _ = db.RouteMember.GetByID(lowMember)
	// One or more consecutive slow timeouts in the second request: the window
	// must have escalated past the base minute (2m for one hit, more if the
	// walk resent).
	minWant := base.Add(2*time.Minute + 2*time.Minute)
	if high.CooldownUntil.Before(minWant) || low.CooldownUntil.Before(minWant) {
		t.Fatalf("escalated cooldown = high %v low %v, want >= %v", high.CooldownUntil, low.CooldownUntil, minWant)
	}
}

func TestSlowGatewayTimeoutPenaltyEscalatesAndResets(t *testing.T) {
	upstream := &queuedRelay{}
	service, _, _, _ := setupProxy(t, upstream)
	base := time.Minute

	// A fast gateway timeout (immediate edge rejection) never advances the
	// streak: only results that pass isSlowGatewayTimeoutResult call
	// observeGatewayTimeoutFailure, so the plain retry-after cooldown stays
	// the whole story for them.
	want := []time.Duration{
		base, 2 * base, 4 * base, 8 * base, 16 * base,
		gatewayTimeoutMaxCooldown, gatewayTimeoutMaxCooldown, gatewayTimeoutMaxCooldown,
	}
	for i, w := range want {
		if got := service.slowGatewayTimeoutPenalty(7, base); got != w {
			t.Fatalf("slow penalty with %d prior fails = %v, want %v", i, got, w)
		}
		service.observeGatewayTimeoutFailure(7)
	}
	// Clearing the member's health resets the streak, so the next slow
	// timeout is back at base.
	service.resetGatewayTimeoutFails(7)
	if got := service.slowGatewayTimeoutPenalty(7, base); got != base {
		t.Fatalf("slow penalty after reset = %v, want %v", got, base)
	}
	// No cooldown configured (base <= 0) stays a no-op.
	if got := service.slowGatewayTimeoutPenalty(7, 0); got != 0 {
		t.Fatalf("slow penalty with zero base = %v, want 0", got)
	}
}

func TestIsSlowGatewayTimeoutResult(t *testing.T) {
	cases := []struct {
		name   string
		result *relay.Result
		want   bool
	}{
		{"nil", nil, false},
		{"transport error", &relay.Result{Err: fmt.Errorf("timeout"), StatusCode: 524, LatencyMs: 125000}, false},
		{"fast 524", gwTimeoutResult(524, 5000), false},
		{"under threshold", gwTimeoutResult(524, 29999), false},
		{"at threshold", gwTimeoutResult(524, 30000), true},
		{"production 524", gwTimeoutResult(524, 125209), true},
		{"slow 504", gwTimeoutResult(504, 120000), true},
		{"slow 522", gwTimeoutResult(522, 60000), true},
		{"not a timeout status", gwTimeoutResult(500, 125000), false},
	}
	for _, tc := range cases {
		if got := isSlowGatewayTimeoutResult(tc.result); got != tc.want {
			t.Fatalf("%s: isSlowGatewayTimeoutResult = %v, want %v", tc.name, got, tc.want)
		}
	}
}
