package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

// A member parked by the probe can still be wearing an account-level cooldown:
// parking only flips enabled/auto_disabled. When the probe later sees it healthy
// again it must clear that cooldown and the failure counter too, or selection
// keeps skipping the "recovered" member until the stale window expires while the
// probe and the admin UI both report it as enabled.
func TestAutoRecoverMemberClearsStaleCooldown(t *testing.T) {
	db := openTestDB(t)
	channelID, err := db.Channel.Create(&domain.Channel{
		Name: "recover-target", BaseURL: "https://api.example.com", Weight: 100, Status: domain.StatusEnabled,
		ModelSyncMode: domain.ModelSyncModeAuto,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	memberID := memberOnRoute(t, db, channelID, "rec-cooldown", true, false)

	// Cooling first (the account-error path), then parked by the probe.
	now := time.Now().UTC()
	if err := db.RouteMember.RecordFailure(memberID, now, 10*time.Minute, "account_error"); err != nil {
		t.Fatalf("record failure: %v", err)
	}
	if n, err := db.RouteMember.AutoDisableMember(memberID, "probe failed 5 times in a row"); err != nil || n != 1 {
		t.Fatalf("park member: n=%d err=%v", n, err)
	}
	if got := getMember(t, db, memberID); got.CooldownUntil == nil || got.FailCount == 0 {
		t.Fatalf("precondition: parked member should still carry the cooldown, got fail_count=%d cooldown=%v",
			got.FailCount, got.CooldownUntil)
	}

	if n, err := db.RouteMember.AutoRecoverMember(memberID); err != nil || n != 1 {
		t.Fatalf("auto recover member: n=%d err=%v", n, err)
	}

	got := getMember(t, db, memberID)
	if !got.Enabled || got.AutoDisabled {
		t.Fatalf("recovered member should be back in rotation, got enabled=%v auto_disabled=%v",
			got.Enabled, got.AutoDisabled)
	}
	if got.CooldownUntil != nil {
		t.Errorf("recovered member kept a stale cooldown (%v): selection would skip it", got.CooldownUntil)
	}
	if got.FailCount != 0 {
		t.Errorf("recovered member kept fail_count=%d: the next failure would escalate from a stale counter", got.FailCount)
	}
	if got.LastError != "" {
		t.Errorf("recovered member kept last_error=%q", got.LastError)
	}
}
