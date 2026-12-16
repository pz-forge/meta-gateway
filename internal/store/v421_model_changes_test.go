package store_test

import (
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func latestRemoved(items []store.ModelChange, model string) store.ModelChange {
	for _, x := range items {
		if x.Kind == "removed" && x.ModelName == model {
			return x
		}
	}
	return store.ModelChange{}
}

func TestModelChangeFlapSuppressesPendingRemoval(t *testing.T) {
	db := openTestDB(t)
	a := syncModeFixture(t, db, "flap", domain.ModelSyncModeManual)
	reconcile(t, db, a, "gone")

	// First disappearance: fresh pending removal, flap count still 0.
	reconcile(t, db, a)
	removed := latestRemoved(mustChanges(t, db).Items, "gone")
	if removed.Status != "pending" || removed.FlapCount != 0 {
		t.Fatalf("first removal: %+v", removed)
	}

	// It comes back and vanishes again: flap 1, still pending.
	reconcile(t, db, a, "gone")
	reconcile(t, db, a)
	changes := mustChanges(t, db)
	removed = latestRemoved(changes.Items, "gone")
	if removed.Status != "pending" || removed.FlapCount != 1 {
		t.Fatalf("second removal: %+v", removed)
	}
	if changes.Summary.Removed != 1 {
		t.Fatalf("second removal should still remind: %+v", changes.Summary)
	}

	// Third disappearance reaches the suppress threshold: the row is kept for
	// audit but never becomes pending, so the alert summary stops counting it.
	reconcile(t, db, a, "gone")
	reconcile(t, db, a)
	changes = mustChanges(t, db)
	removed = latestRemoved(changes.Items, "gone")
	if removed.Status != "ignored" || removed.FlapCount != 2 {
		t.Fatalf("suppressed removal: %+v", removed)
	}
	if changes.Summary.Removed != 0 {
		t.Fatalf("suppressed removal still counted pending: %+v", changes.Summary)
	}

	// Fourth cycle also stays ignored rather than re-opening pending.
	reconcile(t, db, a, "gone")
	reconcile(t, db, a)
	changes = mustChanges(t, db)
	removed = latestRemoved(changes.Items, "gone")
	if removed.Status != "ignored" || removed.FlapCount != 3 {
		t.Fatalf("fourth removal: %+v", removed)
	}
	if changes.Summary.Removed != 0 {
		t.Fatalf("summary after fourth removal: %+v", changes.Summary)
	}
}
