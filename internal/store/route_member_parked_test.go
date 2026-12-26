package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// memberOnRoute creates a route + one member on channelID with the given flags.
//
// park=true routes the member through AutoDisableMember rather than setting
// AutoDisabled on the insert: createRouteMember has no auto_disabled column, so
// a parked member has to be produced by the real probe path to be realistic.
func memberOnRoute(t *testing.T, db *store.DB, channelID int64, model string, enabled, park bool) int64 {
	t.Helper()
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: model, Enabled: true})
	if err != nil {
		t.Fatalf("create route %s: %v", model, err)
	}
	memberID, err := db.RouteMember.Create(&domain.RouteMember{
		RouteID: routeID, ChannelID: channelID, Weight: 100, Enabled: enabled,
	})
	if err != nil {
		t.Fatalf("create member %s: %v", model, err)
	}
	if park {
		if n, err := db.RouteMember.AutoDisableMember(memberID, "probe failed 5 times in a row"); err != nil || n != 1 {
			t.Fatalf("park member %s: n=%d err=%v", model, n, err)
		}
	}
	return memberID
}

// An account-level cooldown must not stamp health marks onto members that are
// already out of rotation: the manual-disable invariant is "enabled = 0 carries
// no fail_count", and channel recovery re-enables whatever it finds marked.
// Production had two hand-disabled members wearing stale account_error marks.
func TestCoolByChannelSkipsDisabledMembers(t *testing.T) {
	db := openTestDB(t)
	channelID, err := db.Channel.Create(&domain.Channel{
		Name: "cool-target", BaseURL: "https://api.example.com", Weight: 100, Status: domain.StatusEnabled,
		ModelSyncMode: domain.ModelSyncModeAuto,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	enabledID := memberOnRoute(t, db, channelID, "cool-a", true, false)
	disabledID := memberOnRoute(t, db, channelID, "cool-b", false, false)
	parkedID := memberOnRoute(t, db, channelID, "cool-c", true, true)

	cooled, err := db.RouteMember.CoolByChannel(channelID, time.Now().UTC(), 5*time.Minute, "account_error")
	if err != nil {
		t.Fatal(err)
	}
	if cooled != 1 {
		t.Fatalf("cooled %d members, want 1 (only the in-rotation member)", cooled)
	}

	if got := getMember(t, db, enabledID); got.FailCount != 1 || got.CooldownUntil == nil || got.LastError != "account_error" {
		t.Errorf("eligible member should be cooled, got fail_count=%d last_error=%q", got.FailCount, got.LastError)
	}
	manual := getMember(t, db, disabledID)
	if manual.FailCount != 0 || manual.CooldownUntil != nil || manual.LastError != "" {
		t.Errorf("hand-disabled member was stamped: fail_count=%d cooldown=%v last_error=%q",
			manual.FailCount, manual.CooldownUntil, manual.LastError)
	}
	parked := getMember(t, db, parkedID)
	if parked.FailCount != 0 || parked.CooldownUntil != nil {
		t.Errorf("probe-parked member was stamped: fail_count=%d cooldown=%v", parked.FailCount, parked.CooldownUntil)
	}
}

// Recovery is keyed on the probe marker, not on fail_count: a hand-disabled
// member that picked up a stale mark somewhere still must not come back, and a
// probe-parked member must lose the marker when it returns to rotation.
func TestRecoverAutoDisabledRevivesOnlyParkedMembers(t *testing.T) {
	db := openTestDB(t)
	channelID, err := db.Channel.Create(&domain.Channel{
		Name: "rec-target", BaseURL: "https://api.example.com", Weight: 100, Status: domain.StatusEnabled,
		ModelSyncMode: domain.ModelSyncModeAuto,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	// Parked by the probe, carrying a failure mark.
	parkedID := memberOnRoute(t, db, channelID, "rec-a", true, true)
	if err := db.RouteMember.RecordFailure(parkedID, time.Now().UTC(), time.Minute, "probe_failed"); err != nil {
		t.Fatal(err)
	}
	// Disabled by hand but stamped with a stale mark (the pre-fix state).
	staleID := memberOnRoute(t, db, channelID, "rec-b", false, false)
	if err := db.RouteMember.RecordFailure(staleID, time.Now().UTC(), time.Minute, "account_error"); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Channel.AutoDisable(channelID); err != nil {
		t.Fatal(err)
	}
	recovered, err := db.Channel.RecoverAutoDisabled(channelID)
	if err != nil {
		t.Fatal(err)
	}
	if !recovered {
		t.Fatal("precondition: channel should have been auto-disabled")
	}

	parked := getMember(t, db, parkedID)
	if !parked.Enabled || parked.AutoDisabled {
		t.Errorf("probe-parked member should return to rotation with the marker cleared, got enabled=%v auto_disabled=%v",
			parked.Enabled, parked.AutoDisabled)
	}
	if parked.FailCount != 0 || parked.CooldownUntil != nil || parked.LastError != "" {
		t.Errorf("recovered member kept health marks: fail_count=%d last_error=%q", parked.FailCount, parked.LastError)
	}
	if stale := getMember(t, db, staleID); stale.Enabled {
		t.Error("channel recovery resurrected a hand-disabled member because of a stale fail_count")
	}
}
