package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/lan/meta-gateway/internal/domain"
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

func TestListModelCooldownsIncludesChannelInfo(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	channel, err := db.Channel.Create(&domain.Channel{Name: "冷却渠道A", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	route, err := db.Route.Create(&domain.Route{ModelPattern: "gpt-x", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	member, err := db.RouteMember.Create(&domain.RouteMember{RouteID: route, ChannelID: channel, Priority: 10, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	until := time.Date(2026, 12, 21, 12, 30, 0, 0, time.UTC)
	h := &AdminHandler{db: db}
	cooldown := proxy.ModelCooldownSnapshot{MemberID: member, Model: "gpt-x", Until: until, RemainingSeconds: 600}
	h.SetModelCooldownSource(fakeCooldownSource{items: []proxy.ModelCooldownSnapshot{cooldown}})
	router := chi.NewRouter()
	router.Route("/admin", h.Register)

	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/admin/model-cooldowns", nil))
	if resp.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", resp.Code, resp.Body.String())
	}
	var body struct {
		Items []struct {
			MemberID    int64  `json:"member_id"`
			Model       string `json:"model"`
			ChannelID   int64  `json:"channel_id"`
			ChannelName string `json:"channel_name"`
		} `json:"items"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v body=%s", err, resp.Body.String())
	}
	if len(body.Items) != 1 {
		t.Fatalf("items=%d, want 1: %s", len(body.Items), resp.Body.String())
	}
	got := body.Items[0]
	if got.MemberID != member || got.ChannelID != channel || got.ChannelName != "冷却渠道A" {
		t.Fatalf("unexpected enrichment: %+v", got)
	}
}

type fakeCooldownClearer struct {
	calls  []string
	result bool
}

func (f *fakeCooldownClearer) ClearModelCooldown(memberID int64, model string) bool {
	f.calls = append(f.calls, fmt.Sprintf("%d/%s", memberID, model))
	return f.result
}

func TestDeleteModelCooldown(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	h := &AdminHandler{db: db}
	clearer := &fakeCooldownClearer{result: true}
	h.SetModelCooldownClearer(clearer)
	router := chi.NewRouter()
	router.Route("/admin", h.Register)

	do := func(target string) (int, string) {
		resp := httptest.NewRecorder()
		router.ServeHTTP(resp, httptest.NewRequest(http.MethodDelete, target, nil))
		return resp.Code, resp.Body.String()
	}

	code, body := do("/admin/model-cooldowns?member_id=7&model=%20Model%20")
	if code != http.StatusOK || !strings.Contains(body, `"cleared":true`) {
		t.Fatalf("clear: code=%d body=%s", code, body)
	}
	if len(clearer.calls) != 1 || clearer.calls[0] != "7/Model" {
		t.Fatalf("clearer calls = %v, want [7/Model]", clearer.calls)
	}
	clearer.result = false
	code, body = do("/admin/model-cooldowns?member_id=7&model=gpt-x")
	if code != http.StatusOK || !strings.Contains(body, `"cleared":false`) {
		t.Fatalf("nothing to clear: code=%d body=%s", code, body)
	}
	for _, bad := range []string{
		"/admin/model-cooldowns?model=gpt-x",
		"/admin/model-cooldowns?member_id=abc&model=gpt-x",
		"/admin/model-cooldowns?member_id=0&model=gpt-x",
		"/admin/model-cooldowns?member_id=7",
		"/admin/model-cooldowns?member_id=7&model=%20",
	} {
		if code, body := do(bad); code != http.StatusBadRequest {
			t.Fatalf("%s: code=%d body=%s, want 400", bad, code, body)
		}
	}

	// No clearer wired must not 500.
	h2 := &AdminHandler{db: db}
	r2 := chi.NewRouter()
	r2.Route("/admin", h2.Register)
	resp := httptest.NewRecorder()
	r2.ServeHTTP(resp, httptest.NewRequest(http.MethodDelete, "/admin/model-cooldowns?member_id=7&model=gpt-x", nil))
	if resp.Code != http.StatusOK || !strings.Contains(resp.Body.String(), `"cleared":false`) {
		t.Fatalf("nil clearer: code=%d body=%s", resp.Code, resp.Body.String())
	}
}
