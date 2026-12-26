package proxy

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/relay"
)

// TestAccountErrorPenaltySequence pins the escalating account_error cooldown:
// first hit keeps the base window, each repeat doubles it up to 24h, and a
// reset (successful relay) returns to the base window.
func TestAccountErrorPenaltySequence(t *testing.T) {
	var s Service
	want := []time.Duration{
		30 * time.Minute, time.Hour, 2 * time.Hour, 4 * time.Hour,
		8 * time.Hour, 16 * time.Hour, 24 * time.Hour, 24 * time.Hour,
	}
	for i, w := range want {
		if got := s.accountErrorPenalty(42, false); got != w {
			t.Fatalf("penalty #%d = %v, want %v", i+1, got, w)
		}
	}
	// Another channel keeps its own independent streak.
	if got := s.accountErrorPenalty(7, false); got != accountErrorCooldown {
		t.Fatalf("other channel penalty = %v, want %v", got, accountErrorCooldown)
	}
	s.resetAccountErrorFails(42)
	if got := s.accountErrorPenalty(42, false); got != accountErrorCooldown {
		t.Fatalf("penalty after reset = %v, want %v", got, accountErrorCooldown)
	}
}

// TestRepeatedAccountErrorEscalatesCooldown reproduces the production pattern:
// an upstream account that is dead (banned / drained) is retried the moment its
// 30m cooldown expires and fails again. Each repeat must double the window
// (30m -> 1h -> 2h ...) instead of re-hitting the dead account every half
// hour. Clearing the member's health (the operator's manual reset) makes the
// member eligible again without resetting the in-memory streak.
func TestRepeatedAccountErrorEscalatesCooldown(t *testing.T) {
	// A permanent account verdict, not a balance shortfall: a shortfall only
	// condemns the priced request (see TestQuotaShortfallRetiresOnlyTheFailingMember).
	quota := `{"error":{"code":"user_relay_banned","message":"您已被封禁"}}`
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusForbidden, quota),
		response(http.StatusOK, `{"ok":true}`),
		response(http.StatusForbidden, quota),
		response(http.StatusOK, `{"ok":true}`),
		response(http.StatusForbidden, quota),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMember, _ := setupProxy(t, upstream)
	fixedNow := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)

	want := []time.Duration{accountErrorCooldown, 2 * accountErrorCooldown, 4 * accountErrorCooldown}
	for i, w := range want {
		// Simulate the cooldown having expired: the member is eligible again.
		if err := db.RouteMember.ClearHealth(highMember); err != nil {
			t.Fatal(err)
		}
		result := service.ChatCompletions(context.Background(), Request{
			RequestID: fmt.Sprintf("req-quota-%d", i),
			Model:     "model",
			Body:      []byte(`{"model":"model"}`),
		})
		if result.Body != nil {
			result.Body.Close()
		}
		if result.Err != nil || result.StatusCode != http.StatusOK {
			t.Fatalf("attempt %d: unexpected result: %+v", i+1, result)
		}
		high, err := db.RouteMember.GetByID(highMember)
		if err != nil {
			t.Fatal(err)
		}
		if high.CooldownUntil == nil {
			t.Fatalf("attempt %d: account error did not cool the member down", i+1)
		}
		if got := high.CooldownUntil.Sub(fixedNow); got != w {
			t.Fatalf("attempt %d: cooldown = %v, want %v", i+1, got, w)
		}
	}
}
