package store_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
)

// Added rows never use candidates (they are remap targets for removals only),
// yet the recorder used to store the round's whole additions list on each of
// them. In production that dead copy was >95% of all candidates_json bytes and
// dominated GET /admin/models/changes.
func TestAddedModelChangeCandidatesOmitted(t *testing.T) {
	db := openTestDB(t)
	a := syncModeFixture(t, db, "a", domain.ModelSyncModeAuto)
	reconcile(t, db, a)
	reconcile(t, db, a, "m1", "m2")
	// Stored value itself must stay empty for new additions.
	var stored string
	if err := db.QueryRow(`SELECT candidates_json FROM model_changes WHERE kind='added' LIMIT 1`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if stored != "[]" {
		t.Fatalf("stored candidates_json = %q, want []", stored)
	}
	got, err := db.ModelChanges()
	if err != nil {
		t.Fatal(err)
	}
	added := 0
	for _, item := range got.Items {
		if item.Kind != "added" {
			continue
		}
		added++
		if item.Candidates == nil || len(item.Candidates) != 0 {
			t.Fatalf("added row leaked candidates: %+v", item)
		}
		raw, _ := json.Marshal(item)
		if !strings.Contains(string(raw), `"candidates":[]`) {
			t.Fatalf("added row candidates must encode as [], got %s", raw)
		}
	}
	if added != 2 {
		t.Fatalf("added rows = %d, want 2", added)
	}
	// Legacy rows (recorded before the fix) still carry the additions list in
	// the DB until the compaction migration runs; the list must mask them.
	if _, err := db.Exec(`UPDATE model_changes SET candidates_json='["legacy"]' WHERE kind='added'`); err != nil {
		t.Fatal(err)
	}
	got, err = db.ModelChanges()
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range got.Items {
		if item.Kind == "added" && len(item.Candidates) != 0 {
			t.Fatalf("legacy candidates leaked through list: %+v", item)
		}
	}
}
