package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func TestAdminModelChangesListFilters(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	channel, err := db.Channel.Create(&domain.Channel{Name: "upstream", Status: domain.StatusEnabled, ModelSyncMode: domain.ModelSyncModeAuto, Weight: 100})
	if err != nil {
		t.Fatal(err)
	}
	sync := func(models ...string) {
		t.Helper()
		if _, err := db.DiscoveredModel.Reconcile(t.Context(), store.ReconcileInput{ChannelID: channel, Models: models, CheckedAt: time.Now()}); err != nil {
			t.Fatal(err)
		}
	}
	sync("old")
	sync("new")
	h := &AdminHandler{db: db}
	router := chi.NewRouter()
	router.Route("/admin", h.Register)
	get := func(path string) *httptest.ResponseRecorder {
		t.Helper()
		request := httptest.NewRequest(http.MethodGet, "/admin/models/changes"+path, nil)
		response := httptest.NewRecorder()
		router.ServeHTTP(response, request)
		return response
	}
	var full store.ModelChanges
	response := get("")
	if response.Code != 200 {
		t.Fatalf("list: %d %s", response.Code, response.Body)
	}
	if err := json.Unmarshal(response.Body.Bytes(), &full); err != nil {
		t.Fatal(err)
	}
	if len(full.Items) != 2 {
		t.Fatalf("fixture items = %d, want 2: %+v", len(full.Items), full.Items)
	}

	pending := get("?status=pending")
	if pending.Code != 200 {
		t.Fatalf("status filter: %d %s", pending.Code, pending.Body)
	}
	var got store.ModelChanges
	if err := json.Unmarshal(pending.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Items) != 2 {
		t.Fatalf("pending items = %d, want 2", len(got.Items))
	}
	for _, item := range got.Items {
		if item.Status != "pending" {
			t.Fatalf("filter leaked status %q", item.Status)
		}
	}
	if got.Summary != full.Summary {
		t.Fatalf("summary should describe the whole set: %+v vs %+v", got.Summary, full.Summary)
	}

	removed := get("?status=pending&kind=removed")
	if removed.Code != 200 {
		t.Fatalf("kind filter: %d %s", removed.Code, removed.Body)
	}
	if err := json.Unmarshal(removed.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Items) != 1 || got.Items[0].Kind != "removed" {
		t.Fatalf("pending+removed: %+v", got.Items)
	}

	added := get("?kind=added")
	if added.Code != 200 {
		t.Fatalf("added filter: %d %s", added.Code, added.Body)
	}
	if err := json.Unmarshal(added.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Items) != 1 {
		t.Fatalf("added items = %d, want 1", len(got.Items))
	}
	for _, item := range got.Items {
		if item.Kind != "added" {
			t.Fatalf("filter leaked kind %q", item.Kind)
		}
	}

	limited := get("?limit=1")
	if limited.Code != 200 {
		t.Fatalf("limit filter: %d %s", limited.Code, limited.Body)
	}
	if err := json.Unmarshal(limited.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Items) != 1 || got.Items[0].ID != full.Items[0].ID {
		t.Fatalf("limit should keep the newest row: %+v", got.Items)
	}

	empty := get("?status=applied")
	if empty.Code != 200 {
		t.Fatalf("empty filter: %d %s", empty.Code, empty.Body)
	}
	if !strings.Contains(empty.Body.String(), `"items":[]`) {
		t.Fatalf("empty filter must still encode items as []: %s", empty.Body)
	}

	for _, path := range []string{"?status=bogus", "?kind=bogus", "?limit=0", "?limit=9999", "?limit=abc"} {
		if resp := get(path); resp.Code != 400 {
			t.Fatalf("%s: got %d, want 400 (%s)", path, resp.Code, resp.Body)
		}
	}
}
