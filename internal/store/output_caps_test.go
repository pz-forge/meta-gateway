package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// TestChannelOutputCapListJoinsChannelName: the console labels a ceiling with
// the channel name so operators do not have to memorise channel ids; a channel
// that no longer exists degrades to an empty name instead of dropping the row.
func TestChannelOutputCapListJoinsChannelName(t *testing.T) {
	db := openTestDB(t)

	ch, err := db.Channel.Create(&domain.Channel{Name: "cap-site", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ChannelOutputCap.Record(ch, "deepseek-v4.1-flash", 4096, "relay"); err != nil {
		t.Fatal(err)
	}
	if err := db.ChannelOutputCap.Record(9999, "orphan-model", 1234, "relay"); err != nil {
		t.Fatal(err)
	}

	list, err := db.ChannelOutputCap.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 {
		t.Fatalf("list len = %d, want 2: %+v", len(list), list)
	}
	byModel := map[string]store.ChannelOutputCap{}
	for _, c := range list {
		byModel[c.Model] = c
	}
	if got := byModel["deepseek-v4.1-flash"]; got.ChannelName != "cap-site" {
		t.Fatalf("channel_name = %q, want cap-site", got.ChannelName)
	}
	if got := byModel["orphan-model"]; got.ChannelName != "" {
		t.Fatalf("orphan channel_name = %q, want empty", got.ChannelName)
	}
}

// TestChannelOutputCapRecordGetListDelete verifies the learned silent output
// ceiling store: upsert bumps observations and keeps the latest ceiling.
func TestChannelOutputCapRecordGetListDelete(t *testing.T) {
	db := openTestDB(t)

	got, err := db.ChannelOutputCap.Get(7, "deepseek-v4.1-flash")
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Fatalf("expected no learned cap, got %+v", got)
	}

	// Invalid inputs are ignored rather than stored.
	if err := db.ChannelOutputCap.Record(0, "m", 100, "relay"); err != nil {
		t.Fatal(err)
	}
	if err := db.ChannelOutputCap.Record(7, "", 100, "relay"); err != nil {
		t.Fatal(err)
	}
	if err := db.ChannelOutputCap.Record(7, "m", 0, "relay"); err != nil {
		t.Fatal(err)
	}

	if err := db.ChannelOutputCap.Record(7, "deepseek-v4.1-flash", 909, "relay"); err != nil {
		t.Fatal(err)
	}
	got, err = db.ChannelOutputCap.Get(7, "deepseek-v4.1-flash")
	if err != nil {
		t.Fatal(err)
	}
	if got == nil {
		t.Fatal("expected learned cap")
	}
	if got.CapTokens != 909 || got.Source != "relay" || got.Observations != 1 {
		t.Fatalf("unexpected first record: %+v", got)
	}
	if got.FirstSeen == "" || got.LastSeen == "" {
		t.Fatalf("timestamps not set: %+v", got)
	}

	// A second observation overwrites the ceiling and bumps observations.
	if err := db.ChannelOutputCap.Record(7, "deepseek-v4.1-flash", 800, "probe"); err != nil {
		t.Fatal(err)
	}
	got, err = db.ChannelOutputCap.Get(7, "deepseek-v4.1-flash")
	if err != nil {
		t.Fatal(err)
	}
	if got.CapTokens != 800 || got.Source != "probe" || got.Observations != 2 {
		t.Fatalf("unexpected updated record: %+v", got)
	}
	if got.FirstSeen > got.LastSeen {
		t.Fatalf("first_seen/last_seen broken: %+v", got)
	}

	// Different model on the same channel is a separate key.
	if err := db.ChannelOutputCap.Record(7, "glm-5.3", 4000, "relay"); err != nil {
		t.Fatal(err)
	}
	list, err := db.ChannelOutputCap.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 {
		t.Fatalf("list len = %d, want 2: %+v", len(list), list)
	}

	if err := db.ChannelOutputCap.Delete(7, "deepseek-v4.1-flash"); err != nil {
		t.Fatal(err)
	}
	got, err = db.ChannelOutputCap.Get(7, "deepseek-v4.1-flash")
	if err != nil {
		t.Fatal(err)
	}
	if got != nil {
		t.Fatalf("cap not deleted: %+v", got)
	}
}

// TestOutputAcceptanceRecordGetAndPending verifies that only newly added,
// enabled members of enabled routes on probe-enabled channels are pending, and
// that recording a verdict takes a member out of the pending set.
func TestOutputAcceptanceRecordGetAndPending(t *testing.T) {
	db := openTestDB(t)
	// The migration backfills legacy members as accepted; start from a clean
	// table so this test controls exactly which members exist.
	if _, err := db.Exec(`DELETE FROM member_output_acceptance`); err != nil {
		t.Fatal(err)
	}

	site, err := db.Site.Create(&domain.Site{Name: "acc-site", BaseURL: "http://example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	newChannel := func(name string, probeDisabled bool) int64 {
		ch, err := db.Channel.Create(&domain.Channel{
			SiteID: ptr(site), Name: name, BaseURL: "http://" + name + ".example.com",
			TypeHint: "openai-compatible", Status: domain.StatusEnabled,
		})
		if err != nil {
			t.Fatal(err)
		}
		if probeDisabled {
			if _, err := db.Exec(`UPDATE channels SET probe_disabled = 1 WHERE id = ?`, ch); err != nil {
				t.Fatal(err)
			}
		}
		return ch
	}
	live := newChannel("acc-live", false)
	live2 := newChannel("acc-live-2", false)
	optedOut := newChannel("acc-opted-out", true)

	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "acc-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	disabledRouteID, err := db.Route.Create(&domain.Route{ModelPattern: "acc-off", Enabled: false})
	if err != nil {
		t.Fatal(err)
	}

	pendingMember, err := db.RouteMember.Create(&domain.RouteMember{RouteID: routeID, ChannelID: live, Priority: 1, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	// Disabled member, disabled route, probe-opted-out channel: none pending.
	if _, err := db.RouteMember.Create(&domain.RouteMember{RouteID: routeID, ChannelID: live2, Priority: 1, Weight: 100, Enabled: false}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RouteMember.Create(&domain.RouteMember{RouteID: disabledRouteID, ChannelID: live, Priority: 1, Weight: 100, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RouteMember.Create(&domain.RouteMember{RouteID: routeID, ChannelID: optedOut, Priority: 1, Weight: 100, Enabled: true}); err != nil {
		t.Fatal(err)
	}

	pending, err := db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].MemberID != pendingMember {
		t.Fatalf("pending = %+v, want only member %d", pending, pendingMember)
	}
	if pending[0].ChannelID != live || pending[0].RouteID != routeID || pending[0].Model != "acc-model" || pending[0].ChannelName != "acc-live" {
		t.Fatalf("unexpected pending row: %+v", pending[0])
	}
	if n, err := db.OutputAcceptance.PendingCount(); err != nil || n != 1 {
		t.Fatalf("PendingCount = %d err=%v, want 1", n, err)
	}

	if err := db.OutputAcceptance.Record(&store.MemberOutputAcceptance{
		MemberID: pendingMember, ChannelID: live, RouteID: routeID, Model: "acc-model",
		UpstreamModel: "deepseek-v4.1-flash", OK: false, CompletionTokens: 909, CapTokens: 909,
		Detail: "silent output cap",
	}); err != nil {
		t.Fatal(err)
	}
	got, err := db.OutputAcceptance.Get(pendingMember)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil {
		t.Fatal("expected stored verdict")
	}
	if got.OK || got.CapTokens != 909 || got.CompletionTokens != 909 || got.UpstreamModel != "deepseek-v4.1-flash" {
		t.Fatalf("unexpected verdict: %+v", got)
	}
	if got.CheckedAt == "" || got.Detail != "silent output cap" {
		t.Fatalf("missing checked_at/detail: %+v", got)
	}

	pending, err = db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending after verdict = %+v, want none", pending)
	}

	// A passing verdict upserts the same row.
	if err := db.OutputAcceptance.Record(&store.MemberOutputAcceptance{
		MemberID: pendingMember, ChannelID: live, RouteID: routeID, Model: "acc-model", OK: true,
		CompletionTokens: 2048, Detail: "budget spent",
	}); err != nil {
		t.Fatal(err)
	}
	got, err = db.OutputAcceptance.Get(pendingMember)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || !got.OK || got.CapTokens != 0 {
		t.Fatalf("unexpected upserted verdict: %+v", got)
	}
	list, err := db.OutputAcceptance.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 {
		t.Fatalf("list len = %d, want 1: %+v", len(list), list)
	}
	if list[0].ChannelName != "acc-live" {
		t.Fatalf("channel_name = %q, want acc-live", list[0].ChannelName)
	}

	// Delete forgets the verdict so the member becomes pending again;
	// non-positive ids are a no-op, not a full-table wipe.
	if err := db.OutputAcceptance.Delete(0); err != nil {
		t.Fatal(err)
	}
	if err := db.OutputAcceptance.Delete(-1); err != nil {
		t.Fatal(err)
	}
	if got, _ := db.OutputAcceptance.Get(pendingMember); got == nil {
		t.Fatal("invalid delete removed the verdict")
	}
	if err := db.OutputAcceptance.Delete(pendingMember); err != nil {
		t.Fatal(err)
	}
	if got, err := db.OutputAcceptance.Get(pendingMember); err != nil || got != nil {
		t.Fatalf("verdict not deleted: got=%+v err=%v", got, err)
	}
	pending, err = db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].MemberID != pendingMember {
		t.Fatalf("pending after delete = %+v, want member %d back", pending, pendingMember)
	}
	if n, err := db.OutputAcceptance.PendingCount(); err != nil || n != 1 {
		t.Fatalf("PendingCount after delete = %d err=%v, want 1", n, err)
	}
}

// TestPendingSkipsCoolingMembersAndDisabledChannels verifies the pending sweep
// ignores rows that cannot be called right now, so a cooling member or a
// switched-off channel never eats a batch slot while live members wait behind.
func TestPendingSkipsCoolingMembersAndDisabledChannels(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`DELETE FROM member_output_acceptance`); err != nil {
		t.Fatal(err)
	}
	site, err := db.Site.Create(&domain.Site{Name: "pending-site", BaseURL: "http://example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	channel, err := db.Channel.Create(&domain.Channel{
		SiteID: ptr(site), Name: "pending-ch", BaseURL: "http://pending.example.com",
		TypeHint: "openai-compatible", Status: domain.StatusEnabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "pending-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	memberID, err := db.RouteMember.Create(&domain.RouteMember{RouteID: routeID, ChannelID: channel, Priority: 1, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	pendingIDs := func() []int64 {
		t.Helper()
		rows, err := db.OutputAcceptance.Pending(10)
		if err != nil {
			t.Fatal(err)
		}
		ids := make([]int64, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.MemberID)
		}
		return ids
	}
	setCooldown := func(value string) {
		t.Helper()
		if _, err := db.Exec(`UPDATE route_members SET cooldown_until = ? WHERE id = ?`, value, memberID); err != nil {
			t.Fatal(err)
		}
	}

	if ids := pendingIDs(); len(ids) != 1 || ids[0] != memberID {
		t.Fatalf("fresh member pending = %v, want [%d]", ids, memberID)
	}

	setCooldown(time.Now().UTC().Add(time.Hour).Format(time.RFC3339))
	if ids := pendingIDs(); len(ids) != 0 {
		t.Fatalf("cooling member pending = %v, want none", ids)
	}

	setCooldown(time.Now().UTC().Add(-time.Hour).Format(time.RFC3339))
	if ids := pendingIDs(); len(ids) != 1 || ids[0] != memberID {
		t.Fatalf("expired cooldown pending = %v, want [%d]", ids, memberID)
	}

	setCooldown("")
	if ids := pendingIDs(); len(ids) != 1 || ids[0] != memberID {
		t.Fatalf("blank cooldown pending = %v, want [%d]", ids, memberID)
	}
	if _, err := db.Exec(`UPDATE route_members SET cooldown_until = NULL WHERE id = ?`, memberID); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Exec(`UPDATE channels SET status = 'disabled' WHERE id = ?`, channel); err != nil {
		t.Fatal(err)
	}
	if ids := pendingIDs(); len(ids) != 0 {
		t.Fatalf("disabled channel pending = %v, want none", ids)
	}

	if _, err := db.Exec(`UPDATE channels SET status = 'enabled' WHERE id = ?`, channel); err != nil {
		t.Fatal(err)
	}
	if ids := pendingIDs(); len(ids) != 1 || ids[0] != memberID {
		t.Fatalf("re-enabled channel pending = %v, want [%d]", ids, memberID)
	}
}

// TestPendingSkipsWildcardRoutes: a wildcard route ("gpt-4*") has no single
// concrete model to probe. Sending the literal pattern upstream only earns a
// 4xx, which the acceptance sweep would store as a permanent failed verdict on
// a healthy member — so wildcard routes must never show up as pending.
func TestPendingSkipsWildcardRoutes(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`DELETE FROM member_output_acceptance`); err != nil {
		t.Fatal(err)
	}
	site, err := db.Site.Create(&domain.Site{Name: "wild-site", BaseURL: "http://example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	channel, err := db.Channel.Create(&domain.Channel{
		SiteID: ptr(site), Name: "wild-ch", BaseURL: "http://wild.example.com",
		TypeHint: "openai-compatible", Status: domain.StatusEnabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	concreteRoute, err := db.Route.Create(&domain.Route{ModelPattern: "wild-concrete", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	concreteMember, err := db.RouteMember.Create(&domain.RouteMember{RouteID: concreteRoute, ChannelID: channel, Priority: 1, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, pattern := range []string{"wild-*", "wild-?-v1", "wild-*-mini"} {
		route, err := db.Route.Create(&domain.Route{ModelPattern: pattern, Enabled: true})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.RouteMember.Create(&domain.RouteMember{RouteID: route, ChannelID: channel, Priority: 1, Weight: 100, Enabled: true}); err != nil {
			t.Fatal(err)
		}
	}

	pending, err := db.OutputAcceptance.Pending(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].MemberID != concreteMember {
		t.Fatalf("pending = %+v, want only concrete member %d", pending, concreteMember)
	}
}

// TestDeleteByChannel drops every learned ceiling and member verdict of one
// channel while leaving the other channels alone — used when a channel's
// upstream changes and when a channel is deleted (the tables have no FK).
func TestDeleteByChannel(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`DELETE FROM member_output_acceptance`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DELETE FROM channel_output_caps`); err != nil {
		t.Fatal(err)
	}

	if n, err := db.ChannelOutputCap.DeleteByChannel(0); err != nil || n != 0 {
		t.Fatalf("cap delete by channel 0 = %d, %v; want 0, nil", n, err)
	}
	if n, err := db.OutputAcceptance.DeleteByChannel(-1); err != nil || n != 0 {
		t.Fatalf("acceptance delete by channel -1 = %d, %v; want 0, nil", n, err)
	}

	for _, model := range []string{"m-a", "m-b"} {
		if err := db.ChannelOutputCap.Record(7, model, 900, "relay"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.ChannelOutputCap.Record(8, "m-a", 800, "relay"); err != nil {
		t.Fatal(err)
	}
	for _, rec := range []*store.MemberOutputAcceptance{
		{MemberID: 101, ChannelID: 7, RouteID: 1, Model: "m-a", OK: true, CompletionTokens: 2048, Detail: "ok"},
		{MemberID: 102, ChannelID: 7, RouteID: 1, Model: "m-b", OK: false, CompletionTokens: 900, Detail: "cap"},
		{MemberID: 103, ChannelID: 8, RouteID: 1, Model: "m-a", OK: true, CompletionTokens: 2048, Detail: "ok"},
	} {
		if err := db.OutputAcceptance.Record(rec); err != nil {
			t.Fatal(err)
		}
	}

	if n, err := db.ChannelOutputCap.DeleteByChannel(7); err != nil || n != 2 {
		t.Fatalf("cap delete by channel 7 = %d, %v; want 2, nil", n, err)
	}
	if n, err := db.OutputAcceptance.DeleteByChannel(7); err != nil || n != 2 {
		t.Fatalf("acceptance delete by channel 7 = %d, %v; want 2, nil", n, err)
	}
	if got, err := db.ChannelOutputCap.Get(7, "m-a"); err != nil || got != nil {
		t.Fatalf("channel 7 cap survived: %+v, %v", got, err)
	}
	if got, err := db.ChannelOutputCap.Get(8, "m-a"); err != nil || got == nil {
		t.Fatalf("channel 8 cap was dropped: %+v, %v", got, err)
	}
	if got, err := db.OutputAcceptance.Get(103); err != nil || got == nil {
		t.Fatalf("channel 8 verdict was dropped: %+v, %v", got, err)
	}
	if got, err := db.OutputAcceptance.Get(101); err != nil || got != nil {
		t.Fatalf("channel 7 verdict survived: %+v, %v", got, err)
	}
}

// TestPurgeOrphansDropsVerdictsOfDeletedMembers: verdicts whose route member is
// gone can never be used again (Pending joins route_members), so the purge has
// to remove them while leaving live members' verdicts untouched.
func TestPurgeOrphansDropsVerdictsOfDeletedMembers(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`DELETE FROM member_output_acceptance`); err != nil {
		t.Fatal(err)
	}
	site, err := db.Site.Create(&domain.Site{Name: "purge-site", BaseURL: "https://purge.example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	channel, err := db.Channel.Create(&domain.Channel{
		SiteID: ptr(site), Name: "purge-ch", BaseURL: "https://purge.example.com",
		TypeHint: "openai-compatible", Status: domain.StatusEnabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "purge-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	liveMember, err := db.RouteMember.Create(&domain.RouteMember{RouteID: routeID, ChannelID: channel, Priority: 1, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range []*store.MemberOutputAcceptance{
		{MemberID: liveMember, ChannelID: channel, RouteID: routeID, Model: "purge-model", OK: true, CompletionTokens: 2048, Detail: "ok"},
		{MemberID: 987654, ChannelID: channel, RouteID: routeID, Model: "purge-model", OK: false, CompletionTokens: 900, Detail: "cap"},
	} {
		if err := db.OutputAcceptance.Record(rec); err != nil {
			t.Fatal(err)
		}
	}

	n, err := db.OutputAcceptance.PurgeOrphans()
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("purged = %d, want 1", n)
	}
	if got, err := db.OutputAcceptance.Get(987654); err != nil || got != nil {
		t.Fatalf("orphan verdict survived: %+v, %v", got, err)
	}
	if got, err := db.OutputAcceptance.Get(liveMember); err != nil || got == nil {
		t.Fatalf("live verdict was dropped: %+v, %v", got, err)
	}
}
