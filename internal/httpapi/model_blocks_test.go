package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

type modelBlockView struct {
	ID          int64  `json:"id"`
	ChannelID   int64  `json:"channel_id"`
	Model       string `json:"model"`
	Reason      string `json:"reason"`
	ChannelName string `json:"channel_name"`
	AgeSeconds  int64  `json:"age_seconds"`
}

func TestListModelBlocksEnrichesChannelNameAndAge(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	channel, err := db.Channel.Create(&domain.Channel{Name: "主渠道A", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.BlockModel(channel, "deepseek-v4-pro", "upstream_status_404"); err != nil {
		t.Fatal(err)
	}
	// A block referencing a channel that no longer exists must still be listed,
	// just with an empty channel_name rather than being dropped.
	if err := db.BlockModel(9999, "ghost-model", "upstream_status_404"); err != nil {
		t.Fatal(err)
	}

	h := &AdminHandler{db: db}
	router := chi.NewRouter()
	router.Route("/admin", h.Register)

	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/admin/model-blocks", nil))
	if resp.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", resp.Code, resp.Body.String())
	}
	var body struct {
		Items []modelBlockView `json:"items"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v body=%s", err, resp.Body.String())
	}
	if len(body.Items) != 2 {
		t.Fatalf("items=%d, want 2: %s", len(body.Items), resp.Body.String())
	}
	byChannel := map[int64]modelBlockView{}
	for _, item := range body.Items {
		byChannel[item.ChannelID] = item
	}
	named, ok := byChannel[channel]
	if !ok || named.ChannelName != "主渠道A" {
		t.Fatalf("channel %d name = %q, want 主渠道A", channel, named.ChannelName)
	}
	if named.Model != "deepseek-v4-pro" || named.Reason != "upstream_status_404" {
		t.Fatalf("unexpected block payload: %+v", named)
	}
	if named.AgeSeconds < 0 {
		t.Fatalf("age_seconds = %d, want >= 0", named.AgeSeconds)
	}
	ghost, ok := byChannel[9999]
	if !ok || ghost.ChannelName != "" {
		t.Fatalf("ghost block = %+v, want empty channel_name", ghost)
	}

	// Empty table must serialize to an empty array, not null.
	emptyDB, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer emptyDB.Close()
	empty := &AdminHandler{db: emptyDB}
	r2 := chi.NewRouter()
	r2.Route("/admin", empty.Register)
	resp2 := httptest.NewRecorder()
	r2.ServeHTTP(resp2, httptest.NewRequest(http.MethodGet, "/admin/model-blocks", nil))
	if resp2.Code != http.StatusOK || !strings.Contains(resp2.Body.String(), `"items":[]`) {
		t.Fatalf("empty: code=%d body=%s", resp2.Code, resp2.Body.String())
	}
}
