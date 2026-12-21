package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func TestChannelDiagnosticsExposeRateLimited(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	channel, err := db.Channel.Create(&domain.Channel{Name: "限流渠道", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	rows := []struct {
		req    string
		status int
		brief  string
	}{
		{"r1", 429, "upstream_status_429"},
		{"r2", 429, "upstream_status_429"},
		{"r3", 502, "upstream_status_502"},
		{"r4", 200, ""},
	}
	for _, row := range rows {
		if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, model, status, completion_outcome, error_brief, created_at) VALUES (?, ?, 'rl-model', ?, 'ok', ?, datetime('now'))`,
			row.req, channel, row.status, row.brief); err != nil {
			t.Fatal(err)
		}
	}

	h := &AdminHandler{db: db}
	router := chi.NewRouter()
	router.Route("/admin", h.Register)

	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, "/admin/channels/"+strconv.FormatInt(channel, 10)+"/diagnostics", nil))
	if resp.Code != http.StatusOK {
		t.Fatalf("code=%d body=%s", resp.Code, resp.Body.String())
	}
	var body struct {
		Models []struct {
			Requests    int64 `json:"requests"`
			Errors      int64 `json:"errors"`
			RateLimited int64 `json:"rate_limited"`
		} `json:"models"`
		Totals struct {
			Requests    int64 `json:"requests"`
			Errors      int64 `json:"errors"`
			RateLimited int64 `json:"rate_limited"`
		} `json:"totals"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v body=%s", err, resp.Body.String())
	}
	if body.Totals.Requests != 4 || body.Totals.Errors != 3 || body.Totals.RateLimited != 2 {
		t.Fatalf("totals = %+v, want requests=4 errors=3 rate_limited=2", body.Totals)
	}
	if len(body.Models) != 1 || body.Models[0].RateLimited != 2 {
		t.Fatalf("models = %+v, want one with rate_limited=2", body.Models)
	}
}
