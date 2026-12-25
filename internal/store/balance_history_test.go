package store_test

import (
	"testing"
	"time"
)

func TestBalanceHistoryInsertListPrune(t *testing.T) {
	db := openTestDB(t)

	now := time.Now().UTC()
	// Seed two channels across three days.
	days := []time.Time{
		now.AddDate(0, 0, -2),
		now.AddDate(0, 0, -1),
		now,
	}
	for i, day := range days {
		if err := db.InsertBalanceHistory(1, "ch-a", int64(1000+i*100), day); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.InsertBalanceHistory(2, "ch-b", 999, days[2]); err != nil {
		t.Fatal(err)
	}

	points, err := db.ListBalanceHistory(2) // last 2 days
	if err != nil {
		t.Fatal(err)
	}
	// Expect ch-a (-1, 0) and ch-b (0) → 3 rows; the -2 day row is outside.
	if len(points) != 3 {
		t.Fatalf("len = %d, want 3 (rows %+v)", len(points), points)
	}
	if points[0].ChannelName != "ch-a" || points[0].Balance != 1100 {
		t.Fatalf("first point = %+v", points[0])
	}
	if points[2].ChannelName != "ch-b" || points[2].Balance != 999 {
		t.Fatalf("last point = %+v", points[2])
	}

	pruned, err := db.PruneBalanceHistory(1) // keep 1 day
	if err != nil {
		t.Fatal(err)
	}
	if pruned != 2 { // ch-a -1 day and ch-a -2 day gone; ch-a 0 and ch-b 0 remain
		t.Fatalf("pruned = %d, want 2", pruned)
	}
	remaining, err := db.ListBalanceHistory(30)
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 2 {
		t.Fatalf("remaining = %d, want 2", len(remaining))
	}
}

// The digest asks for one row per channel: the sweep writes several snapshots a
// day, and a plain list would show each channel three times and bury the cheapest
// one. Ordering must be cheapest-first so the digest's "top 3" is meaningful.
func TestLatestBalanceByChannel(t *testing.T) {
	db := openTestDB(t)
	now := time.Now().UTC()

	// ch-a: three snapshots, the newest is the expensive one — the earlier
	// cheaper rows must NOT win, only recency matters here.
	for i, day := range []time.Time{now.Add(-12 * time.Hour), now.Add(-6 * time.Hour), now.Add(-time.Hour)} {
		if err := db.InsertBalanceHistory(1, "ch-a", int64(500+i*100), day); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.InsertBalanceHistory(2, "ch-b", 42, now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	// Outside the 7-day window: must not appear at all.
	if err := db.InsertBalanceHistory(3, "ch-old", 1, now.Add(-30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}

	points, err := db.LatestBalanceByChannel(7)
	if err != nil {
		t.Fatal(err)
	}
	if len(points) != 2 {
		t.Fatalf("len = %d, want 2 (rows %+v)", len(points), points)
	}
	// Cheapest first: ch-b (42) before ch-a (700, the newest ch-a snapshot).
	if points[0].ChannelName != "ch-b" || points[0].Balance != 42 {
		t.Fatalf("cheapest = %+v", points[0])
	}
	if points[1].ChannelName != "ch-a" || points[1].Balance != 700 {
		t.Fatalf("latest ch-a = %+v", points[1])
	}
	if points[0].ProbedAt.IsZero() {
		t.Fatal("probed_at should parse into ProbedAt")
	}

	// A non-positive or oversized window falls back to 7 days rather than
	// querying "the last -3 days" or scanning the whole table.
	if points, err = db.LatestBalanceByChannel(0); err != nil || len(points) != 2 {
		t.Fatalf("default window: len = %d, err = %v", len(points), err)
	}
}
