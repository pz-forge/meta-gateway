package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/store"
)

type fakeCooldownSource struct {
	items []proxy.ModelCooldownSnapshot
}

func (f fakeCooldownSource) ModelCooldowns() []proxy.ModelCooldownSnapshot { return f.items }

func TestListModelCooldowns(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	until := time.Date(2026, 12, 21, 12, 30, 0, 0, time.UTC)
	h := &AdminHandler{db: db}
	h.SetModelCooldownSource(fakeCooldownSource{items: []proxy.ModelCooldownSnapshot{
		{MemberID: 5, Model: "gpt-x", Until: until, RemainingSeconds: 600},
		{MemberID: 6, Model: "gpt-y", Until: until, RemainingSeconds: 300},
		{MemberID: 5, Model: "gpt-z", Until: until, RemainingSeconds: 60},
	}})
	router := chi.NewRouter()
	router.Route("/admin", h.Register)

	get := func(target string) (int, []proxy.ModelCooldownSnapshot) {
		resp := httptest.NewRecorder()
		router.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, target, nil))
		var body struct {
			Items []proxy.ModelCooldownSnapshot `json:"items"`
		}
		_ = json.Unmarshal(resp.Body.Bytes(), &body)
		return resp.Code, body.Items
	}

	code, items := get("/admin/model-cooldowns")
	if code != http.StatusOK || len(items) != 3 {
		t.Fatalf("unfiltered: code=%d items=%d, want 200/3", code, len(items))
	}
	code, items = get("/admin/model-cooldowns?member_id=5")
	if code != http.StatusOK || len(items) != 2 {
		t.Fatalf("member filter: code=%d items=%d, want 200/2", code, len(items))
	}
	code, items = get("/admin/model-cooldowns?model=GPT-Y")
	if code != http.StatusOK || len(items) != 1 || items[0].MemberID != 6 {
		t.Fatalf("model filter: code=%d items=%+v, want 1 item for member 6", code, items)
	}
	code, _ = get("/admin/model-cooldowns?member_id=abc")
	if code != http.StatusBadRequest {
		t.Fatalf("bad member_id: code=%d, want 400", code)
	}

	// No source wired (unit tests) must still return an empty list, not 500.
	h2 := &AdminHandler{db: db}
	r2 := chi.NewRouter()
	r2.Route("/admin", h2.Register)
	resp := httptest.NewRecorder()
	r2.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/admin/model-cooldowns", nil))
	if resp.Code != http.StatusOK || resp.Body.String() == "" {
		t.Fatalf("nil source: code=%d body=%s", resp.Code, resp.Body)
	}
	if want := `"items":[]`; !strings.Contains(resp.Body.String(), want) {
		t.Fatalf("nil source body = %s, want %s", resp.Body.String(), want)
	}
}
