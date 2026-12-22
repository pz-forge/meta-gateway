package httpapi_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lan/meta-gateway/internal/config"
)

// rawDoChat posts a chat completion and tolerates non-2xx, so a test can drive
// the cache with failing upstream replies.
func rawDoChat(t *testing.T, base, token, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("chat: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(raw)
}

type cacheStatsView struct {
	Entries          int    `json:"entries"`
	Hits             uint64 `json:"hits"`
	Misses           uint64 `json:"misses"`
	UnstoredError    uint64 `json:"unstored_error"`
	UnstoredStatus   uint64 `json:"unstored_status"`
	UnstoredOverflow uint64 `json:"unstored_overflow"`
	UnstoredCanceled uint64 `json:"unstored_canceled"`
	UnstoredTotal    uint64 `json:"unstored_total"`
	SkippedSampling  uint64 `json:"skipped_sampling"`
	Bytes            int64  `json:"bytes"`
	MaxBodyBytes     int64  `json:"max_body_bytes"`
}

func readCacheStats(t *testing.T, base string) cacheStatsView {
	t.Helper()
	status, raw := adminGetV415(t, base+"/admin/response-cache/stats")
	if status != http.StatusOK {
		t.Fatalf("stats status=%d raw=%s", status, raw)
	}
	var stats cacheStatsView
	if err := json.Unmarshal(raw, &stats); err != nil {
		t.Fatalf("decode stats: %v raw=%s", err, raw)
	}
	return stats
}

// A cache-eligible request whose upstream reply is an error never reaches the
// cache, and the stats card must say why instead of leaving misses > entries
// unexplained.
func TestResponseCacheCountsUnstoredStatus(t *testing.T) {
	var calls int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":{"message":"upstream exploded"}}`)
	}))
	t.Cleanup(upstream.Close)

	base, token, _ := setupServerWithConfig(t, upstream.URL, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 64
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"will fail"}],"temperature":0}`
	if code, raw := rawDoChat(t, base, token, body); code == http.StatusOK {
		t.Fatalf("upstream 500 should not surface as 200, body=%s", raw)
	}

	stats := readCacheStats(t, base)
	if stats.UnstoredStatus != 1 || stats.UnstoredTotal != 1 {
		t.Fatalf("unstored_status=%d unstored_total=%d, want 1/1", stats.UnstoredStatus, stats.UnstoredTotal)
	}
	if stats.Entries != 0 {
		t.Fatalf("entries = %d, want 0 (a failed response must not be cached)", stats.Entries)
	}
}

// A reply larger than the capture cap is dropped on purpose; the drop is now
// counted as "overflow" rather than silently vanishing from the miss total.
func TestResponseCacheCountsUnstoredOverflow(t *testing.T) {
	var calls int32
	big := `{"id":"big","choices":[{"message":{"role":"assistant","content":"` + strings.Repeat("x", 4096) + `"}}]}`
	upstream := newCountingUpstream(t, &calls, big)

	base, token, _ := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 1
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"too big"}],"temperature":0}`
	if code, raw := rawDoChat(t, base, token, body); code != http.StatusOK {
		t.Fatalf("status=%d body=%s", code, raw)
	}

	stats := readCacheStats(t, base)
	if stats.UnstoredOverflow != 1 || stats.UnstoredTotal != 1 {
		t.Fatalf("unstored_overflow=%d unstored_total=%d, want 1/1", stats.UnstoredOverflow, stats.UnstoredTotal)
	}
	if stats.Entries != 0 {
		t.Fatalf("entries = %d, want 0 (an oversized body must not be cached)", stats.Entries)
	}
}

// The happy path keeps the explainers at zero and still stores the entry, so
// the new counters cannot mask a working cache.
func TestResponseCacheStoredReplyKeepsUnstoredZero(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"id":"ok","choices":[{"message":{"role":"assistant","content":"fine"}}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`)
	base, token, _ := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 64
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"cache me"}],"temperature":0}`
	if _, header := doChat(t, base, token, body, nil); header.Get("X-Meta-Cache") != "MISS" {
		t.Fatalf("first X-Meta-Cache=%q, want MISS", header.Get("X-Meta-Cache"))
	}
	if _, header := doChat(t, base, token, body, nil); header.Get("X-Meta-Cache") != "HIT" {
		t.Fatalf("second X-Meta-Cache=%q, want HIT", header.Get("X-Meta-Cache"))
	}

	stats := readCacheStats(t, base)
	if stats.Entries != 1 || stats.Hits != 1 || stats.Misses != 1 {
		t.Fatalf("entries=%d hits=%d misses=%d, want 1/1/1", stats.Entries, stats.Hits, stats.Misses)
	}
	if stats.UnstoredTotal != 0 {
		t.Fatalf("unstored_total = %d, want 0", stats.UnstoredTotal)
	}
}
