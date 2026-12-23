package store_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
)

// /admin/model-capabilities/catalog embeds this state object as status.state.
// Its sources/errors fields are declared string[] in the console's TypeScript
// types; they used to encode as JSON null whenever the stored columns were
// empty because splitNonEmpty returned a nil slice.
func TestCatalogStateEmptyListsEncodeAsArrays(t *testing.T) {
	db := openTestDB(t)
	if err := db.ModelCatalog.SaveCatalogState(&domain.CatalogSyncState{
		SyncedAt:  "2026-12-24T00:00:00Z",
		Requested: 3, Matched: 3,
	}); err != nil {
		t.Fatal(err)
	}
	state, err := db.ModelCatalog.GetCatalogState()
	if err != nil {
		t.Fatal(err)
	}
	if state == nil {
		t.Fatal("expected saved state")
	}
	if state.Sources == nil {
		t.Fatal("Sources is nil; JSON would encode null")
	}
	if state.Errors == nil {
		t.Fatal("Errors is nil; JSON would encode null")
	}
	blob, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(blob), `"sources":null`) || strings.Contains(string(blob), `"errors":null`) {
		t.Fatalf("null array in JSON: %s", blob)
	}
	if !strings.Contains(string(blob), `"sources":[]`) || !strings.Contains(string(blob), `"errors":[]`) {
		t.Fatalf("empty arrays not encoded as []: %s", blob)
	}
}
