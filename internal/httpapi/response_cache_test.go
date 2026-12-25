package httpapi_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/config"
)

func TestResponseCacheReplaysIdenticalRequest(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"id":"chatcmpl-1","choices":[{"message":{"role":"assistant","content":"cached answer"}}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`)

	base, token, db := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 64
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"same prompt"}],"temperature":0}`

	first, firstHeader := doChat(t, base, token, body, nil)
	if firstHeader.Get("X-Meta-Cache") != "MISS" {
		t.Fatalf("first request X-Meta-Cache=%q, want MISS", firstHeader.Get("X-Meta-Cache"))
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("upstream calls after first request = %d, want 1", got)
	}

	second, secondHeader := doChat(t, base, token, body, nil)
	if secondHeader.Get("X-Meta-Cache") != "HIT" {
		t.Fatalf("second request X-Meta-Cache=%q, want HIT", secondHeader.Get("X-Meta-Cache"))
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("upstream calls after replay = %d, want 1 (cache hit must not call upstream)", got)
	}
	if second != first {
		t.Fatalf("replayed body differs:\nfirst:  %s\nsecond: %s", first, second)
	}

	// The hit is booked with zero tokens / zero cost and billing_status=cached.
	var tokens int
	var cost float64
	var status string
	deadline := time.Now().Add(2 * time.Second)
	var err error
	for {
		err = db.QueryRow("SELECT total_tokens, cost, billing_status FROM usage_records ORDER BY id DESC LIMIT 1").Scan(&tokens, &cost, &status)
		if (err == nil && status == "cached") || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("cached usage not recorded: %v", err)
	}
	if status != "cached" {
		t.Fatalf("latest billing_status=%q, want cached", status)
	}
	if tokens != 0 || cost != 0 {
		t.Fatalf("cached hit booked tokens=%d cost=%v, want 0/0", tokens, cost)
	}
}

func TestResponseCacheReplaysStreamingRequest(t *testing.T) {
	var calls int32
	const sse = "data: {\"id\":\"chatcmpl-s\",\"choices\":[{\"delta\":{\"content\":\"hi\"},\"index\":0}]}\n\n" +
		"data: {\"id\":\"chatcmpl-s\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\",\"index\":0}],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":3,\"total_tokens\":8}}\n\n" +
		"data: [DONE]\n\n"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sse)
	}))
	t.Cleanup(srv.Close)

	base, token, db := setupServerWithConfig(t, srv.URL, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 64
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"stream me"}],"temperature":0,"stream":true}`

	first, firstHeader := doChat(t, base, token, body, nil)
	if firstHeader.Get("X-Meta-Cache") != "MISS" {
		t.Fatalf("first stream X-Meta-Cache=%q, want MISS", firstHeader.Get("X-Meta-Cache"))
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("upstream calls after first stream = %d, want 1", got)
	}

	second, secondHeader := doChat(t, base, token, body, nil)
	if secondHeader.Get("X-Meta-Cache") != "HIT" {
		t.Fatalf("second stream X-Meta-Cache=%q, want HIT", secondHeader.Get("X-Meta-Cache"))
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("upstream calls after stream replay = %d, want 1", got)
	}
	if second != first {
		t.Fatalf("replayed SSE differs:\nfirst:  %s\nsecond: %s", first, second)
	}
	if ct := secondHeader.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("replayed Content-Type=%q, want text/event-stream", ct)
	}

	var tokens int
	var status string
	deadline := time.Now().Add(2 * time.Second)
	var err error
	for {
		err = db.QueryRow("SELECT total_tokens, billing_status FROM usage_records ORDER BY id DESC LIMIT 1").Scan(&tokens, &status)
		if (err == nil && status == "cached") || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("cached usage not recorded: %v", err)
	}
	if status != "cached" || tokens != 0 {
		t.Fatalf("stream replay billing status=%q tokens=%d, want cached/0", status, tokens)
	}
}

// An upstream stream that stops without [DONE] or a finish_reason must not be
// cached: replaying it would hand every identical request a truncated answer
// (and book it as a free cache hit) until the TTL expires.
func TestResponseCacheSkipsTruncatedStream(t *testing.T) {
	var calls int32
	const truncated = "data: {\"id\":\"chatcmpl-t\",\"choices\":[{\"delta\":{\"content\":\"partial\"},\"index\":0}]}\n\n"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, truncated)
	}))
	t.Cleanup(srv.Close)

	base, token, _ := setupServerWithConfig(t, srv.URL, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 64
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"truncate me"}],"temperature":0,"stream":true}`
	for i := 0; i < 2; i++ {
		_, header := doChat(t, base, token, body, nil)
		if header.Get("X-Meta-Cache") == "HIT" {
			t.Fatalf("request %d was served from a cached truncated stream", i)
		}
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("upstream calls=%d, want 2 (a truncated stream must not be cached)", got)
	}

	status, stats, raw := adminCall(t, base, "GET", "/admin/response-cache/stats", nil)
	if status != http.StatusOK {
		t.Fatalf("stats: %d %s", status, raw)
	}
	if got := stats["unstored_incomplete"]; got != float64(2) {
		t.Fatalf("unstored_incomplete=%v, want 2 (stats=%v)", got, stats)
	}
}

func TestResponseCacheSkipsSampledRequests(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"choices":[{"message":{"role":"assistant","content":"x"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)

	base, token, _ := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"warm"}],"temperature":0.7}`
	for i := 0; i < 2; i++ {
		_, header := doChat(t, base, token, body, nil)
		if header.Get("X-Meta-Cache") == "HIT" {
			t.Fatalf("request %d was served from cache despite temperature=0.7", i)
		}
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("upstream calls = %d, want 2 (sampled requests must not be cached)", got)
	}
}

func TestResponseCacheHonorsNoStore(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"choices":[{"message":{"role":"assistant","content":"x"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)

	base, token, _ := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"warm"}]}`
	doChat(t, base, token, body, nil)
	_, header := doChat(t, base, token, body, map[string]string{"X-Meta-Cache-Control": "no-store"})
	if header.Get("X-Meta-Cache") == "HIT" {
		t.Fatal("no-store request must not be answered from cache")
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("upstream calls = %d, want 2", got)
	}
}

func TestResponseCacheDisabledByDefault(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"choices":[{"message":{"role":"assistant","content":"x"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)

	base, token, _ := setupServer(t, upstream)
	body := `{"model":"gpt-test","messages":[{"role":"user","content":"warm"}],"temperature":0}`
	for i := 0; i < 2; i++ {
		_, header := doChat(t, base, token, body, nil)
		if header.Get("X-Meta-Cache") != "" {
			t.Fatalf("cache header %q present although cache is disabled by default", header.Get("X-Meta-Cache"))
		}
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("upstream calls = %d, want 2", got)
	}
}

func newCountingUpstream(t *testing.T, calls *int32, reply string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(calls, 1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func doChat(t *testing.T, base, token, body string, headers map[string]string) (string, http.Header) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d body=%s", resp.StatusCode, raw)
	}
	return string(raw), resp.Header
}

// A cached response must never be replayed to a different downstream key: the
// exact-match key used to hash only path+body, so key B could receive a model
// answer that key A was allowed to use but key B was not. The cache key now
// folds in the downstream key (and its model policy / route group).
func TestResponseCacheIsScopedToDownstreamKey(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"id":"c","choices":[{"message":{"role":"assistant","content":"first"}}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`)
	base, tokenA, _ := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 64
	})
	status, created, raw := adminCall(t, base, "POST", "/admin/downstream-keys", map[string]string{"name": "second", "scopes": "relay"})
	if status != http.StatusCreated {
		t.Fatalf("create second key: %d %s", status, raw)
	}
	tokenB, _ := created["token"].(string)
	if tokenB == "" {
		t.Fatalf("no token for second key: %s", raw)
	}

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"same prompt"}],"temperature":0}`
	_, hA := doChat(t, base, tokenA, body, nil)
	if got := hA.Get("X-Meta-Cache"); got != "MISS" {
		t.Fatalf("key A first X-Meta-Cache=%q, want MISS", got)
	}
	_, hB := doChat(t, base, tokenB, body, nil)
	if hB.Get("X-Meta-Cache") == "HIT" {
		t.Fatal("second downstream key replayed another key's cached response")
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("upstream calls = %d, want 2 (second key must reach upstream)", got)
	}
	// Same key still gets its own cache hit.
	_, hA2 := doChat(t, base, tokenA, body, nil)
	if got := hA2.Get("X-Meta-Cache"); got != "HIT" {
		t.Fatalf("key A repeat X-Meta-Cache=%q, want HIT", got)
	}
}

func TestResponseCacheCoalescesConcurrentRequests(t *testing.T) {
	var calls int32
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"coalesced"}}],"usage":{"prompt_tokens":2,"completion_tokens":2,"total_tokens":4}}`)
	}))
	t.Cleanup(srv.Close)

	base, token, db := setupServerWithConfig(t, srv.URL, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayRequestCoalesce = true
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"same"}]}`
	const n = 5
	type outcome struct {
		header http.Header
		err    error
	}
	out := make(chan outcome, n)
	for i := 0; i < n; i++ {
		go func() {
			_, header, err := postChatRaw(base, token, body)
			out <- outcome{header, err}
		}()
	}
	// Wait until the leader is in flight, give followers a moment to join it,
	// then let the leader's upstream call finish.
	deadline := time.Now().Add(2 * time.Second)
	for atomic.LoadInt32(&calls) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(150 * time.Millisecond)
	close(release)

	hits, coalesced, misses := 0, 0, 0
	for i := 0; i < n; i++ {
		r := <-out
		if r.err != nil {
			t.Fatalf("request failed: %v", r.err)
		}
		switch r.header.Get("X-Meta-Cache") {
		case "HIT":
			hits++
		case "COALESCED":
			if age := r.header.Get("X-Meta-Cache-Age"); age != "" {
				t.Fatalf("COALESCED response must not carry X-Meta-Cache-Age, got %q", age)
			}
			coalesced++
		case "MISS":
			misses++
		}
	}
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("upstream calls = %d, want 1 (concurrent identical requests should coalesce)", got)
	}
	if misses != 1 || coalesced != n-1 || hits != 0 {
		t.Fatalf("misses=%d coalesced=%d hits=%d, want misses=1 coalesced=%d hits=0", misses, coalesced, hits, n-1)
	}
	// The console stats and proxy logs keep coalesced separate from cache hits.
	status, raw := adminGetV415(t, base+"/admin/response-cache/stats")
	if status != http.StatusOK {
		t.Fatalf("stats status=%d raw=%s", status, raw)
	}
	var stats struct {
		Hits      uint64 `json:"hits"`
		Coalesced uint64 `json:"coalesced"`
	}
	if err := json.Unmarshal(raw, &stats); err != nil {
		t.Fatalf("decode stats: %v raw=%s", err, raw)
	}
	if stats.Hits != 0 || stats.Coalesced != n-1 {
		t.Fatalf("stats hits=%d coalesced=%d, want 0/%d", stats.Hits, stats.Coalesced, n-1)
	}
	var coalescedLogs int
	deadline = time.Now().Add(2 * time.Second)
	for {
		if err := db.QueryRow("SELECT COUNT(*) FROM proxy_logs WHERE coalesced = 1").Scan(&coalescedLogs); err == nil && coalescedLogs == n-1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("coalesced proxy log count = %d, want %d", coalescedLogs, n-1)
		}
		time.Sleep(10 * time.Millisecond)
	}
	var hitLogs int
	if err := db.QueryRow("SELECT COUNT(*) FROM proxy_logs WHERE cache_hit = 1").Scan(&hitLogs); err != nil {
		t.Fatal(err)
	}
	if hitLogs != 0 {
		t.Fatalf("cache_hit proxy log count = %d, want 0", hitLogs)
	}
	status, raw = adminGetV415(t, base+"/admin/proxy-logs?coalesced=1&limit=10")
	if status != http.StatusOK {
		t.Fatalf("proxy-logs coalesced status=%d raw=%s", status, raw)
	}
	var listed []struct {
		Coalesced bool `json:"coalesced"`
		CacheHit  bool `json:"cache_hit"`
	}
	if err := json.Unmarshal(raw, &listed); err != nil {
		t.Fatalf("decode logs: %v raw=%s", err, raw)
	}
	if len(listed) != n-1 {
		t.Fatalf("coalesced filter returned %d rows, want %d", len(listed), n-1)
	}
	for _, row := range listed {
		if !row.Coalesced || row.CacheHit {
			t.Fatalf("coalesced filter row = %+v", row)
		}
	}
}

func TestResponseCacheAdminClear(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"choices":[{"message":{"role":"assistant","content":"x"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
	base, token, _ := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"clear me"}]}`
	doChat(t, base, token, body, nil)
	if _, header := doChat(t, base, token, body, nil); header.Get("X-Meta-Cache") != "HIT" {
		t.Fatalf("expected HIT before clear, got %q", header.Get("X-Meta-Cache"))
	}

	req, err := http.NewRequest(http.MethodPost, base+"/admin/response-cache/clear", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer admin-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("clear status = %d, want 200", resp.StatusCode)
	}

	if _, header := doChat(t, base, token, body, nil); header.Get("X-Meta-Cache") != "MISS" {
		t.Fatalf("expected MISS after clear, got %q", header.Get("X-Meta-Cache"))
	}
}

func TestResponseCacheStatsEndpoint(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"id":"x","choices":[{"message":{"role":"assistant","content":"hi"}}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`)
	base, token, _ := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"stats"}],"temperature":0}`
	doChat(t, base, token, body, nil) // MISS
	if _, header := doChat(t, base, token, body, nil); header.Get("X-Meta-Cache") != "HIT" {
		t.Fatalf("expected HIT on second request, got %q", header.Get("X-Meta-Cache"))
	}

	req, err := http.NewRequest(http.MethodGet, base+"/admin/response-cache/stats", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer admin-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stats status = %d, want 200", resp.StatusCode)
	}
	var stats struct {
		Enabled          bool    `json:"enabled"`
		Entries          int     `json:"entries"`
		Hits             uint64  `json:"hits"`
		Misses           uint64  `json:"misses"`
		HitRate          float64 `json:"hit_rate"`
		SavedTotalTokens uint64  `json:"saved_total_tokens"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if !stats.Enabled {
		t.Fatal("stats.enabled=false, want true")
	}
	if stats.Hits != 1 || stats.Misses != 1 {
		t.Fatalf("hits=%d misses=%d, want 1/1", stats.Hits, stats.Misses)
	}
	if stats.Entries != 1 {
		t.Fatalf("entries=%d, want 1", stats.Entries)
	}
	if stats.SavedTotalTokens != 8 {
		t.Fatalf("saved_total_tokens=%d, want 8", stats.SavedTotalTokens)
	}
	if stats.HitRate < 0.49 || stats.HitRate > 0.51 {
		t.Fatalf("hit_rate=%v, want ~0.5", stats.HitRate)
	}
}

func TestResponseCacheStatsDisabled(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"choices":[{"message":{"role":"assistant","content":"x"}}],"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}`)
	base, _, _ := setupServer(t, upstream)

	req, err := http.NewRequest(http.MethodGet, base+"/admin/response-cache/stats", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer admin-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var stats struct {
		Enabled bool `json:"enabled"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if stats.Enabled {
		t.Fatal("stats.enabled=true for disabled cache, want false")
	}
}

func postChatRaw(base, token, body string) (string, http.Header, error) {
	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(body))
	if err != nil {
		return "", nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return string(raw), resp.Header, fmt.Errorf("status %d: %s", resp.StatusCode, raw)
	}
	return string(raw), resp.Header, nil
}
