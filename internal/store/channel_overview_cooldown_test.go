package store

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

// channelOverviewCooldownFixture builds an enabled channel with one route
// member and a passing probe so the derived health state can be checked.
func channelOverviewCooldownFixture(t *testing.T, db *DB) (channelID, memberID int64, base time.Time) {
	t.Helper()
	channelID = v424TestChannel(t, db)
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "cooldown-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	res, err := db.Exec(`INSERT INTO route_members (route_id, channel_id, priority, weight, enabled, created_at, updated_at)
		VALUES (?, ?, 1, 100, 1, datetime('now'), datetime('now'))`, routeID, channelID)
	if err != nil {
		t.Fatal(err)
	}
	if memberID, err = res.LastInsertId(); err != nil {
		t.Fatal(err)
	}
	base = time.Now().UTC().Truncate(time.Second)
	if _, err := db.Exec(
		`UPDATE channels SET last_probe_at=?, last_probe_ok=1, last_probe_error='', last_probe_verdict='' WHERE id=?`,
		base.Format(time.RFC3339Nano), channelID,
	); err != nil {
		t.Fatal(err)
	}
	return channelID, memberID, base
}

func findOverview(t *testing.T, db *DB, channelID int64, now time.Time) domain.ChannelOverview {
	t.Helper()
	overviews, err := db.Channel.ListOverviews(now)
	if err != nil {
		t.Fatal(err)
	}
	for _, overview := range overviews {
		if overview.Channel.ID == channelID {
			return overview
		}
	}
	t.Fatalf("channel %d missing from ListOverviews", channelID)
	return domain.ChannelOverview{}
}

func TestChannelOverviewIgnoresExpiredMemberCooldown(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	channelID, memberID, base := channelOverviewCooldownFixture(t, db)
	if err := db.RouteMember.RecordFailure(memberID, base, 5*time.Minute, "upstream_status_503"); err != nil {
		t.Fatal(err)
	}

	active := findOverview(t, db, channelID, base.Add(time.Minute))
	if active.CoolingMemberCount != 1 || active.FailureCount != 1 || active.LastError == "" {
		t.Fatalf("active cooldown not reported: cooling=%d failures=%d lastError=%q",
			active.CoolingMemberCount, active.FailureCount, active.LastError)
	}
	if active.HealthState != domain.HealthStateDegraded || active.HealthReason != "route_cooling" {
		t.Fatalf("active cooldown health = %s/%s, want degraded/route_cooling", active.HealthState, active.HealthReason)
	}

	expired := findOverview(t, db, channelID, base.Add(10*time.Minute))
	if expired.CoolingMemberCount != 0 || expired.FailureCount != 0 || expired.LastError != "" {
		t.Fatalf("expired cooldown still reported: cooling=%d failures=%d lastError=%q",
			expired.CoolingMemberCount, expired.FailureCount, expired.LastError)
	}
	if expired.HealthState != domain.HealthStateHealthy || expired.HealthReason != "probe_ok" {
		t.Fatalf("expired cooldown health = %s/%s, want healthy/probe_ok", expired.HealthState, expired.HealthReason)
	}
}

// TestChannelOverviewCooldownBoundaryIsTimeNotText guards the comparison used
// by ListOverviews: cooldown_until is stored as RFC3339Nano text, so comparing
// it as a raw string misjudges a whole-second timestamp against a fractional
// "now" ("...00Z" sorts after "...00.5Z" because 'Z' > '.'). A cooldown ending
// at the passed instant is expired and must not keep the channel degraded.
func TestChannelOverviewCooldownBoundaryIsTimeNotText(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	channelID, memberID, base := channelOverviewCooldownFixture(t, db)
	if err := db.RouteMember.RecordFailure(memberID, base, 5*time.Minute, "account_error"); err != nil {
		t.Fatal(err)
	}
	// Rewrite the cooldown to a whole-second timestamp exactly at base+5m,
	// then evaluate at half a second past it: text compare says "active".
	if _, err := db.Exec(
		`UPDATE route_members SET cooldown_until=?, fail_count=3, last_error=? WHERE id=?`,
		base.Add(5*time.Minute).Format(time.RFC3339), "account_error", memberID,
	); err != nil {
		t.Fatal(err)
	}

	overview := findOverview(t, db, channelID, base.Add(5*time.Minute+500*time.Millisecond))
	if overview.CoolingMemberCount != 0 || overview.FailureCount != 0 || overview.LastError != "" {
		t.Fatalf("expired whole-second cooldown still reported: cooling=%d failures=%d lastError=%q",
			overview.CoolingMemberCount, overview.FailureCount, overview.LastError)
	}
	if overview.HealthState != domain.HealthStateHealthy {
		t.Fatalf("health = %s (%s), want healthy", overview.HealthState, overview.HealthReason)
	}

	// Half a second before the boundary the cooldown is still active.
	before := findOverview(t, db, channelID, base.Add(5*time.Minute-500*time.Millisecond))
	if before.CoolingMemberCount != 1 || before.FailureCount != 3 {
		t.Fatalf("active cooldown missed: cooling=%d failures=%d", before.CoolingMemberCount, before.FailureCount)
	}
}
