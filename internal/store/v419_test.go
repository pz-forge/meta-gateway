package store

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func TestGCDeletesConfigStateFalseFailures(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ch := &domain.Channel{Name: "v419-health", Status: domain.StatusEnabled}
	channelID, err := db.Channel.Create(ch)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	if err := db.HealthHistory.Append(channelID, "probe", true, 100, "", now); err != nil {
		t.Fatal(err)
	}
	if err := db.HealthHistory.Append(channelID, "probe", false, 0, "channel_disabled", now); err != nil {
		t.Fatal(err)
	}
	if err := db.HealthHistory.Append(channelID, "probe", false, 0, "channel_not_found", now); err != nil {
		t.Fatal(err)
	}
	// Recent must not surface legacy config-state rows even before GC runs.
	recent, err := db.HealthHistory.Recent(channelID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(recent) != 1 || !recent[0].OK {
		t.Fatalf("recent = %+v, want only the ok probe", recent)
	}
	res, err := db.GC()
	if err != nil {
		t.Fatalf("gc: %v", err)
	}
	if res.HealthFalseFailures != 2 {
		t.Fatalf("health_false_failures = %d, want 2 (res=%+v)", res.HealthFalseFailures, res)
	}
	var left int
	if err := db.QueryRow(`SELECT COUNT(*) FROM channel_health_history WHERE verdict IN ('channel_disabled','channel_not_found')`).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if left != 0 {
		t.Fatalf("remaining config-state rows = %d, want 0", left)
	}
	// The unused kind index is dropped by migration 158.
	var idx int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_health_history_kind'`).Scan(&idx); err != nil {
		t.Fatal(err)
	}
	if idx != 0 {
		t.Fatalf("idx_health_history_kind still exists")
	}
}
