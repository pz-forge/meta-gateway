package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

// A failure must never shorten a longer park. An account-wide failure (banned,
// negative balance) parks every member of the channel for 30m..24h; a later,
// cheaper failure category on the same row - a transport blip worth 60s, a 5xx
// worth 5m - used to overwrite cooldown_until outright. The member came back
// into rotation minutes later, hit the same dead account and was parked again,
// so the escalation counter said "4th consecutive failure" while the window it
// gated had collapsed to 60s.
func TestRecordFailureNeverShortensLongerCooldown(t *testing.T) {
	db := openTestDB(t)
	channelID, err := db.Channel.Create(&domain.Channel{
		Name: "no-shorten", BaseURL: "https://api.example.com", Weight: 100, Status: domain.StatusEnabled,
		ModelSyncMode: domain.ModelSyncModeAuto,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	memberID := memberOnRoute(t, db, channelID, "no-shorten", true, false)

	now := time.Now().UTC()
	if err := db.RouteMember.RecordFailure(memberID, now, 4*time.Hour, "account_error"); err != nil {
		t.Fatalf("record account failure: %v", err)
	}
	parked := getMember(t, db, memberID)
	if parked.CooldownUntil == nil {
		t.Fatalf("precondition: expected an account cooldown")
	}

	if err := db.RouteMember.RecordFailure(memberID, now.Add(time.Minute), time.Minute, "transport_error"); err != nil {
		t.Fatalf("record transport failure: %v", err)
	}
	after := getMember(t, db, memberID)
	if after.CooldownUntil == nil {
		t.Fatalf("transport failure dropped the account cooldown")
	}
	if after.CooldownUntil.Before(*parked.CooldownUntil) {
		t.Fatalf("cooldown shortened from %s to %s", parked.CooldownUntil, after.CooldownUntil)
	}
	// The escalation counter still advances: the failure was consecutive.
	if after.FailCount <= parked.FailCount {
		t.Fatalf("fail_count = %d, want > %d", after.FailCount, parked.FailCount)
	}
}

// The same rule on the channel-wide writer: a channel already parked for hours
// must not have all of its members pulled back in by a shorter account penalty.
func TestCoolByChannelNeverShortensLongerCooldown(t *testing.T) {
	db := openTestDB(t)
	channelID, err := db.Channel.Create(&domain.Channel{
		Name: "cool-no-shorten", BaseURL: "https://api.example.com", Weight: 100, Status: domain.StatusEnabled,
		ModelSyncMode: domain.ModelSyncModeAuto,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	memberID := memberOnRoute(t, db, channelID, "cool-no-shorten", true, false)

	now := time.Now().UTC()
	if n, err := db.RouteMember.CoolByChannel(channelID, now, 8*time.Hour, "account_error"); err != nil || n != 1 {
		t.Fatalf("cool channel: n=%d err=%v", n, err)
	}
	parked := getMember(t, db, memberID)
	if parked.CooldownUntil == nil {
		t.Fatalf("precondition: expected a channel-wide cooldown")
	}

	if n, err := db.RouteMember.CoolByChannel(channelID, now.Add(time.Minute), 30*time.Minute, "account_error"); err != nil || n != 1 {
		t.Fatalf("cool channel again: n=%d err=%v", n, err)
	}
	after := getMember(t, db, memberID)
	if after.CooldownUntil == nil || after.CooldownUntil.Before(*parked.CooldownUntil) {
		t.Fatalf("channel cooldown shortened: before=%v after=%v", parked.CooldownUntil, after.CooldownUntil)
	}

	// A genuinely longer penalty still replaces the window.
	if _, err := db.RouteMember.CoolByChannel(channelID, now.Add(2*time.Minute), 24*time.Hour, "account_error"); err != nil {
		t.Fatalf("cool channel longer: %v", err)
	}
	longer := getMember(t, db, memberID)
	if longer.CooldownUntil == nil || !longer.CooldownUntil.After(*after.CooldownUntil) {
		t.Fatalf("longer penalty not applied: before=%v after=%v", after.CooldownUntil, longer.CooldownUntil)
	}
}
