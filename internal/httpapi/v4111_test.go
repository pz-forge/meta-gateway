package httpapi_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/lan/meta-gateway/internal/config"
)

func adminWrite(t *testing.T, method, url string, payload any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if payload != nil {
		encoded, _ := json.Marshal(payload)
		reader = bytes.NewReader(encoded)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer admin-secret")
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, body
}

// An operator write that changes routing must drop the exact-match response
// cache: entries are only valid for the routing that produced them, and with a
// 1h TTL an operator who just fixed a route would otherwise keep getting the
// old replies for identical requests. Lifetime counters must survive the flush.
func TestAdminWriteInvalidatesResponseCache(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"id":"chatcmpl-1","choices":[{"message":{"role":"assistant","content":"old route answer"}}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`)
	base, token, db := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 3600
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 64
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"same prompt"}],"temperature":0}`
	if _, h := doChat(t, base, token, body, nil); h.Get("X-Meta-Cache") != "MISS" {
		t.Fatalf("first X-Meta-Cache=%q, want MISS", h.Get("X-Meta-Cache"))
	}
	if _, h := doChat(t, base, token, body, nil); h.Get("X-Meta-Cache") != "HIT" {
		t.Fatalf("second X-Meta-Cache=%q, want HIT", h.Get("X-Meta-Cache"))
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("calls before admin write = %d, want 1", got)
	}

	var channelID int64
	if err := db.QueryRow("SELECT id FROM channels LIMIT 1").Scan(&channelID); err != nil {
		t.Fatal(err)
	}
	status, respBody := adminWrite(t, http.MethodPut, fmt.Sprintf("%s/admin/channels/%d", base, channelID), map[string]any{"weight": 77})
	if status != http.StatusOK {
		t.Fatalf("channel update status=%d body=%s", status, respBody)
	}

	// The very next identical request must reach the upstream again instead of
	// replaying the answer that the old routing produced.
	if _, h := doChat(t, base, token, body, nil); h.Get("X-Meta-Cache") == "HIT" {
		t.Fatal("identical request was replayed from cache after an admin channel write")
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("calls after admin write = %d, want 2 (cache entry must be dropped)", got)
	}

	// Lifetime counters stay intact; only the entries were flushed.
	status, respBody = adminWrite(t, http.MethodGet, base+"/admin/response-cache/stats", nil)
	if status != http.StatusOK {
		t.Fatalf("stats status=%d body=%s", status, respBody)
	}
	var stats struct {
		Entries uint64 `json:"entries"`
		Hits    uint64 `json:"hits"`
	}
	if err := json.Unmarshal(respBody, &stats); err != nil {
		t.Fatalf("stats JSON: %v body=%s", err, respBody)
	}
	if stats.Hits != 1 {
		t.Fatalf("hits after invalidation = %d, want 1 (counters must survive)", stats.Hits)
	}
	if stats.Entries != 1 {
		t.Fatalf("entries after invalidation = %d, want 1 (only the post-write miss is cached)", stats.Entries)
	}
}

// A route write must invalidate as well; route edits are the most common way an
// upstream assignment changes.
func TestAdminRouteWriteInvalidatesResponseCache(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"id":"chatcmpl-2","choices":[{"message":{"role":"assistant","content":"answer"}}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`)
	base, token, db := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 3600
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 64
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"route invalidation"}],"temperature":0}`
	doChat(t, base, token, body, nil)
	if _, h := doChat(t, base, token, body, nil); h.Get("X-Meta-Cache") != "HIT" {
		t.Fatalf("expected HIT before route write, got %q", h.Get("X-Meta-Cache"))
	}

	var routeID int64
	var pattern string
	if err := db.QueryRow("SELECT id, model_pattern FROM routes LIMIT 1").Scan(&routeID, &pattern); err != nil {
		t.Fatal(err)
	}
	status, respBody := adminWrite(t, http.MethodPut, fmt.Sprintf("%s/admin/routes/%d", base, routeID), map[string]any{"model_pattern": pattern, "enabled": true, "routing_mode": "auto", "notes": "cache-invalidation-test"})
	if status != http.StatusOK {
		t.Fatalf("route update status=%d body=%s", status, respBody)
	}
	if _, h := doChat(t, base, token, body, nil); h.Get("X-Meta-Cache") == "HIT" {
		t.Fatal("identical request was replayed from cache after an admin route write")
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("calls after route write = %d, want 2", got)
	}
}
