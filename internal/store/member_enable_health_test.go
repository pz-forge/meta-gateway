package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

// Turning a parked member back on is an explicit "put it back into rotation".
// If a stale cooldown survives, selection keeps skipping it for the rest of the
// window while the admin UI shows it enabled, so the operator's switch looks
// broken. Production carried two disabled members with a future cooldown.
func TestPatchEnableClearsStaleHealth(t *testing.T) {
	db := openTestDB(t)
	channelID, err := db.Channel.Create(&domain.Channel{
		Name: "patch-enable", BaseURL: "https://api.example.com", Weight: 100, Status: domain.StatusEnabled,
		ModelSyncMode: domain.ModelSyncModeAuto,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	memberID := memberOnRoute(t, db, channelID, "patch-enable-m1", true, false)

	// Parked by hand while an account cooldown is still running.
	if err := db.RouteMember.RecordFailure(memberID, time.Now().UTC(), 10*time.Minute, "account_error"); err != nil {
		t.Fatalf("record failure: %v", err)
	}
	if err := db.RouteMember.PatchConfiguration(&domain.RouteMember{ID: memberID, Enabled: false}, map[string]bool{"enabled": true}); err != nil {
		t.Fatalf("disable member: %v", err)
	}
	// The disable branch cleared the mark; stamp a fresh one, which is exactly
	// what a channel-wide cooldown did to parked rows.
	if err := db.RouteMember.RecordFailure(memberID, time.Now().UTC(), 10*time.Minute, "account_error"); err != nil {
		t.Fatalf("record failure again: %v", err)
	}

	if err := db.RouteMember.PatchConfiguration(&domain.RouteMember{ID: memberID, Enabled: true}, map[string]bool{"enabled": true}); err != nil {
		t.Fatalf("enable member: %v", err)
	}

	got := getMember(t, db, memberID)
	if !got.Enabled || got.AutoDisabled {
		t.Fatalf("member should be enabled, got enabled=%v auto_disabled=%v", got.Enabled, got.AutoDisabled)
	}
	if got.CooldownUntil != nil {
		t.Errorf("enabled member kept a stale cooldown (%v): selection would skip it", got.CooldownUntil)
	}
	if got.FailCount != 0 {
		t.Errorf("enabled member kept fail_count=%d", got.FailCount)
	}
	if got.LastError != "" {
		t.Errorf("enabled member kept last_error=%q", got.LastError)
	}
}

// The clearing above must not fire for a member that was already serving: a
// configuration save that merely resends enabled=true would otherwise wipe a
// live cooldown and send traffic straight back into a rate-limited upstream.
func TestPatchEnableKeepsLiveCooldownForServingMember(t *testing.T) {
	db := openTestDB(t)
	channelID, err := db.Channel.Create(&domain.Channel{
		Name: "patch-keep", BaseURL: "https://api.example.com", Weight: 100, Status: domain.StatusEnabled,
		ModelSyncMode: domain.ModelSyncModeAuto,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	memberID := memberOnRoute(t, db, channelID, "patch-keep-m1", true, false)
	if err := db.RouteMember.RecordFailure(memberID, time.Now().UTC(), 10*time.Minute, "rate_limited"); err != nil {
		t.Fatalf("record failure: %v", err)
	}

	if err := db.RouteMember.PatchConfiguration(&domain.RouteMember{ID: memberID, Enabled: true}, map[string]bool{"enabled": true}); err != nil {
		t.Fatalf("patch member: %v", err)
	}

	got := getMember(t, db, memberID)
	if got.CooldownUntil == nil {
		t.Error("a serving member's live cooldown was wiped by a configuration save")
	}
	if got.FailCount == 0 {
		t.Error("a serving member's failure counter was wiped by a configuration save")
	}
}
