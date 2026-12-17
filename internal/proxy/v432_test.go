package proxy

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

// TestAccountErrorCoolsWholeChannelAcrossRoutes reproduces the production
// pattern where one upstream account (channel) ran out of quota: an
// account_error belongs to the channel's account, so every route member of
// that channel — sibling members on the same route and members of the channel
// on other routes — must be cooled down together. Previously only the hit row
// was cooled, the next request picked a sibling member and failed with 403
// again.
func TestAccountErrorCoolsWholeChannelAcrossRoutes(t *testing.T) {
	quota := `{"error":{"code":"insufficient_user_quota","message":"预扣费额度失败, 用户剩余额度: $0.009"}}`
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusForbidden, quota),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)
	high, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}
	// A sibling member of the same channel on the same route (a different
	// group, as the route_member unique key is route+channel+group), and a
	// member of the same channel on another route: both share the dead
	// account and must be cooled with it.
	sibling, err := db.RouteMember.Create(&domain.RouteMember{RouteID: high.RouteID, ChannelID: high.ChannelID, GroupName: "alt", Priority: 5, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	otherRoute, err := db.Route.Create(&domain.Route{ModelPattern: "other-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	otherMember, err := db.RouteMember.Create(&domain.RouteMember{RouteID: otherRoute, ChannelID: high.ChannelID, Priority: 10, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-account-error-whole-channel",
		Model:     "model",
		Body:      []byte(`{"model":"model"}`),
	})
	if result.Body != nil {
		result.Body.Close()
	}
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}

	fixedNow := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	wantUntil := fixedNow.Add(accountErrorCooldown)
	for name, id := range map[string]int64{"hit": highMember, "sibling": sibling, "other route": otherMember} {
		m, err := db.RouteMember.GetByID(id)
		if err != nil {
			t.Fatal(err)
		}
		if m.CooldownUntil == nil {
			t.Fatalf("%s member was not cooled down", name)
		}
		if !m.CooldownUntil.Equal(wantUntil) {
			t.Fatalf("%s cooldown = %v, want %v", name, m.CooldownUntil, wantUntil)
		}
		if m.LastError != "account_error" {
			t.Fatalf("%s last_error = %q, want account_error", name, m.LastError)
		}
	}
	// The healthy fallback channel is untouched.
	low, err := db.RouteMember.GetByID(lowMember)
	if err != nil {
		t.Fatal(err)
	}
	if low.CooldownUntil != nil {
		t.Fatalf("low member should not be cooled, got %v", low.CooldownUntil)
	}
	// An account_error is recoverable (the quota window resets) and already
	// handled by the escalating cooldown: it must not accumulate toward
	// auto-disable.
	ch, err := db.Channel.GetByID(high.ChannelID)
	if err != nil {
		t.Fatal(err)
	}
	if ch.ConsecutiveFailures != 0 {
		t.Fatalf("consecutive_failures = %d, want 0", ch.ConsecutiveFailures)
	}
	if ch.Status != domain.StatusEnabled {
		t.Fatalf("channel status = %q, want enabled", ch.Status)
	}
}

// TestAccountErrorDoesNotAutoDisableChannel drives five consecutive
// account_errors through the full relay path: the channel must stay enabled
// instead of being auto-disabled by the 5-failure threshold.
func TestAccountErrorDoesNotAutoDisableChannel(t *testing.T) {
	quota := `{"error":{"code":"insufficient_user_quota","message":"预扣费额度失败, 用户剩余额度: $0.009"}}`
	results := make([]*relay.Result, 0, 10)
	for i := 0; i < 5; i++ {
		results = append(results, response(http.StatusForbidden, quota), response(http.StatusForbidden, quota))
	}
	upstream := &queuedRelay{results: results}
	service, db, highMember, lowMember := setupProxy(t, upstream)
	high, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		// Simulate the cooldown window having expired so the channel is
		// eligible again for the next attempt.
		if err := db.RouteMember.ClearHealth(highMember); err != nil {
			t.Fatal(err)
		}
		if err := db.RouteMember.ClearHealth(lowMember); err != nil {
			t.Fatal(err)
		}
		result := service.ChatCompletions(context.Background(), Request{
			RequestID: "req-account-error-no-disable",
			Model:     "model",
			Body:      []byte(`{"model":"model"}`),
		})
		if result.Body != nil {
			result.Body.Close()
		}
		if result.StatusCode != http.StatusForbidden {
			t.Fatalf("attempt %d: status = %d, want 403", i+1, result.StatusCode)
		}
	}
	ch, err := db.Channel.GetByID(high.ChannelID)
	if err != nil {
		t.Fatal(err)
	}
	if ch.ConsecutiveFailures != 0 {
		t.Fatalf("consecutive_failures = %d, want 0", ch.ConsecutiveFailures)
	}
	if ch.Status != domain.StatusEnabled {
		t.Fatalf("channel status = %q, want enabled (account_error must not auto-disable)", ch.Status)
	}
}

// TestCoolByChannelFailCountEscalatesWithinWindow pins the per-row fail_count
// rule of CoolByChannel: a repeat inside the active cooldown increments the
// count, an expired window starts a fresh cycle, and other channels stay
// untouched.
func TestCoolByChannelFailCountEscalatesWithinWindow(t *testing.T) {
	upstream := &queuedRelay{}
	_, db, highMember, lowMember := setupProxy(t, upstream)
	high, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)

	if n, err := db.RouteMember.CoolByChannel(high.ChannelID, now, 30*time.Minute, "account_error"); err != nil || n != 1 {
		t.Fatalf("CoolByChannel = (%d, %v), want (1, nil)", n, err)
	}
	m, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}
	if m.FailCount != 1 || m.CooldownUntil == nil || !m.CooldownUntil.Equal(now.Add(30*time.Minute)) {
		t.Fatalf("first cool: fail_count=%d cooldown=%v", m.FailCount, m.CooldownUntil)
	}

	// A repeat inside the active window escalates fail_count.
	if _, err := db.RouteMember.CoolByChannel(high.ChannelID, now.Add(10*time.Minute), time.Hour, "account_error"); err != nil {
		t.Fatal(err)
	}
	m, _ = db.RouteMember.GetByID(highMember)
	if m.FailCount != 2 || m.CooldownUntil == nil || !m.CooldownUntil.Equal(now.Add(70*time.Minute)) {
		t.Fatalf("repeat cool: fail_count=%d cooldown=%v", m.FailCount, m.CooldownUntil)
	}

	// After the window expires the next cool starts a fresh cycle.
	if _, err := db.RouteMember.CoolByChannel(high.ChannelID, now.Add(5*time.Hour), 30*time.Minute, "account_error"); err != nil {
		t.Fatal(err)
	}
	m, _ = db.RouteMember.GetByID(highMember)
	if m.FailCount != 1 {
		t.Fatalf("expired cool: fail_count=%d, want 1", m.FailCount)
	}

	// Members of another channel are untouched.
	low, _ := db.RouteMember.GetByID(lowMember)
	if low.CooldownUntil != nil || low.FailCount != 0 {
		t.Fatalf("low member touched: cooldown=%v fail_count=%d", low.CooldownUntil, low.FailCount)
	}
}
