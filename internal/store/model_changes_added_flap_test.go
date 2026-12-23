package store_test

import (
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// A model oscillating in and out of a channel's list used to leave a pending
// "added" row every time it came back: the removal side was already suppressed
// via flap_count, the addition side never was, so an unstable channel kept the
// triage queue non-empty forever. Additions must follow the same suppression.
func TestAddedModelChangeFlapSuppressed(t *testing.T) {
	db := openTestDB(t)
	a := syncModeFixture(t, db, "a", domain.ModelSyncModeAuto)
	reconcile(t, db, a)
	reconcile(t, db, a, "m1")
	reconcile(t, db, a)
	reconcile(t, db, a, "m1")
	reconcile(t, db, a)
	reconcile(t, db, a, "m1")
	changes, err := db.ModelChanges()
	if err != nil {
		t.Fatal(err)
	}
	var added []store.ModelChange
	for _, item := range changes.Items {
		if item.Kind == "added" && item.ModelName == "m1" {
			added = append(added, item)
		}
	}
	if len(added) != 3 {
		t.Fatalf("added rows = %d, want 3", len(added))
	}
	// Sorted newest first: row 1 pending (first appearance), row 2 pending
	// (one flap), row 3 ignored (flap_count reached the suppress threshold).
	if added[0].Status != "ignored" {
		t.Fatalf("flapping addition status = %q, want ignored (flap=%d)", added[0].Status, added[0].FlapCount)
	}
	if added[0].FlapCount < store.ModelChangeFlapSuppressThreshold {
		t.Fatalf("flapping addition flap_count = %d, want >= %d", added[0].FlapCount, store.ModelChangeFlapSuppressThreshold)
	}
	if added[2].FlapCount != 0 {
		t.Fatalf("first addition flap_count = %d, want 0 (%+v)", added[2].FlapCount, added[2])
	}
	if added[1].FlapCount == 0 {
		t.Fatalf("second addition flap_count = 0, want > 0 after one flap (%+v)", added[1])
	}
	for _, item := range changes.Items {
		if item.ModelName == "m1" && item.Status == "pending" {
			t.Fatalf("flapping model still pending: %+v", item)
		}
	}
	// A legacy pending added row that already carries a high flap_count must be
	// cleared by the GC sweep too (the sweep used to look at removals only).
	if _, err := db.Exec(`UPDATE model_changes SET status='pending' WHERE kind='added' AND status='ignored'`); err != nil {
		t.Fatal(err)
	}
	ignored, err := db.IgnoreFlappingModelChanges()
	if err != nil {
		t.Fatal(err)
	}
	if ignored != 1 {
		t.Fatalf("sweep ignored = %d, want 1", ignored)
	}
}
