package httpapi_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/config"
	"github.com/lan/meta-gateway/internal/domain"
)

func adminGetV415(t *testing.T, url string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer admin-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}

func TestResponseCacheHitWritesProxyLog(t *testing.T) {
	var calls int32
	upstream := newCountingUpstream(t, &calls, `{"id":"chatcmpl-1","choices":[{"message":{"role":"assistant","content":"cached answer"}}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`)
	base, token, db := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 64
	})
	body := `{"model":"gpt-test","messages":[{"role":"user","content":"log me"}],"temperature":0}`
	if _, header := doChat(t, base, token, body, nil); header.Get("X-Meta-Cache") != "MISS" {
		t.Fatalf("first request X-Meta-Cache=%q", header.Get("X-Meta-Cache"))
	}
	if _, header := doChat(t, base, token, body, nil); header.Get("X-Meta-Cache") != "HIT" {
		t.Fatalf("second request X-Meta-Cache=%q", header.Get("X-Meta-Cache"))
	}
	var count int
	deadline := time.Now().Add(2 * time.Second)
	for {
		if err := db.QueryRow("SELECT COUNT(*) FROM proxy_logs WHERE cache_hit = 1 AND status = 200 AND channel_id = 0").Scan(&count); err == nil && count == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cache hit proxy log count = %d, want 1", count)
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The admin log filter must surface the cached row.
	status, raw := adminGetV415(t, base+"/admin/proxy-logs?cache_hit=1&limit=10")
	if status != http.StatusOK {
		t.Fatalf("proxy-logs status=%d raw=%s", status, raw)
	}
	var listed []struct {
		CacheHit bool `json:"cache_hit"`
		Status   int  `json:"status"`
	}
	if err := json.Unmarshal(raw, &listed); err != nil {
		t.Fatalf("decode logs: %v raw=%s", err, raw)
	}
	if len(listed) != 1 || !listed[0].CacheHit || listed[0].Status != 200 {
		t.Fatalf("cache_hit filter result = %+v", listed)
	}
}

func TestChannelDiagnosticsEndpoint(t *testing.T) {
	base, _, db := setupServerWithConfig(t, "http://127.0.0.1:1", nil)
	chID, err := db.Channel.Create(&domain.Channel{Name: "diag-upstream", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	rows := []domain.ProxyLog{
		{RequestID: "diag-1", ChannelID: chID, Model: "reason-a", Status: 502, ErrorBrief: "transport", ErrorDetail: "http2: timeout awaiting response headers"},
		{RequestID: "diag-2", ChannelID: chID, Model: "reason-a", Status: 502, ErrorBrief: "stream_interrupted", ErrorDetail: "first byte timeout after 30s"},
		{RequestID: "diag-3", ChannelID: chID, Model: "reason-a", Status: 200, CompletionOutcome: "ok", Stream: true, FirstByteMs: 1200, TotalMs: 5000},
		{RequestID: "diag-4", ChannelID: chID, Model: "reason-a", Status: 200, CompletionOutcome: "ok", Stream: true, FirstByteMs: 32000, TotalMs: 90000},
		{RequestID: "diag-5", ChannelID: chID, Model: "reason-a", Status: 200, CompletionOutcome: "ok", LatencyMs: 8000, TotalMs: 8000},
	}
	for i := range rows {
		if _, err := db.ProxyLog.Insert(&rows[i]); err != nil {
			t.Fatalf("insert log: %v", err)
		}
	}
	// first_byte_ms/total_ms are attached after insert by the relay, so set them
	// directly here to exercise percentile aggregation.
	if _, err := db.Exec("UPDATE proxy_logs SET first_byte_ms = 1200, total_ms = 5000 WHERE request_id = 'diag-3'"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE proxy_logs SET first_byte_ms = 32000, total_ms = 90000 WHERE request_id = 'diag-4'"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE proxy_logs SET total_ms = 8000 WHERE request_id = 'diag-5'"); err != nil {
		t.Fatal(err)
	}
	status, raw := adminGetV415(t, fmt.Sprintf("%s/admin/channels/%d/diagnostics?days=7", base, chID))
	if status != http.StatusOK {
		t.Fatalf("diagnostics status=%d raw=%s", status, raw)
	}
	var resp struct {
		ChannelID int64 `json:"channel_id"`
		Days      int   `json:"days"`
		Models    []struct {
			Model             string `json:"model"`
			Requests          int64  `json:"requests"`
			HeaderTimeouts    int64  `json:"header_timeouts"`
			FirstByteTimeouts int64  `json:"first_byte_timeouts"`
			FirstByteP50Ms    int    `json:"first_byte_p50_ms"`
			FirstByteP95Ms    int    `json:"first_byte_p95_ms"`
			NonStreamP95Ms    int    `json:"non_stream_p95_ms"`
		} `json:"models"`
		Totals struct {
			Requests          int64 `json:"requests"`
			HeaderTimeouts    int64 `json:"header_timeouts"`
			FirstByteTimeouts int64 `json:"first_byte_timeouts"`
		} `json:"totals"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode diagnostics: %v raw=%s", err, raw)
	}
	if resp.ChannelID != chID || len(resp.Models) != 1 || resp.Models[0].Model != "reason-a" {
		t.Fatalf("diagnostics response = %+v", resp)
	}
	m := resp.Models[0]
	if m.Requests != 5 || m.HeaderTimeouts != 1 || m.FirstByteTimeouts != 1 {
		t.Fatalf("diagnostics counts = %+v", m)
	}
	if m.FirstByteP50Ms != 1200 || m.FirstByteP95Ms != 32000 || m.NonStreamP95Ms != 8000 {
		t.Fatalf("diagnostics percentiles = %+v", m)
	}
	if resp.Totals.Requests != 5 || resp.Totals.HeaderTimeouts != 1 || resp.Totals.FirstByteTimeouts != 1 {
		t.Fatalf("diagnostics totals = %+v", resp.Totals)
	}
}

func TestUnmatchedCatalogModelsEndpoint(t *testing.T) {
	base, _, db := setupServerWithConfig(t, "http://127.0.0.1:1", nil)
	quote := domain.PriceQuoteSnapshot{
		Model: "deepseek-v4.1-flash", ScopeKey: "catalog:deepseek-v4.1-flash", Source: "catalog", Purpose: "reference",
		Status: "calculable", Unit: domain.QuoteUnit{Kind: "iso", Code: "USD"},
		Values:    domain.QuoteValues{Mode: "token", Input: float64PtrInline(2), Output: float64PtrInline(8)},
		ExpiresAt: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano),
	}
	if _, err := db.SavePriceQuote(quote); err != nil {
		t.Fatal(err)
	}
	for _, model := range []string{"deepseek-v4.1-flash-fuli", "mystery-model-xyz", "mystery-model-xyz"} {
		row := domain.ProxyLog{RequestID: "req-" + model + "-" + time.Now().Format("150405.000000"), Model: model, Status: 200}
		if _, err := db.ProxyLog.Insert(&row); err != nil {
			t.Fatal(err)
		}
	}
	status, raw := adminGetV415(t, base+"/admin/model-pricing/unmatched?days=7&limit=5")
	if status != http.StatusOK {
		t.Fatalf("unmatched status=%d raw=%s", status, raw)
	}
	var resp struct {
		Days  int `json:"days"`
		Items []struct {
			Model    string `json:"model"`
			Requests int64  `json:"requests"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode unmatched: %v raw=%s", err, raw)
	}
	if len(resp.Items) != 1 || resp.Items[0].Model != "mystery-model-xyz" || resp.Items[0].Requests != 2 {
		t.Fatalf("unmatched items = %+v", resp.Items)
	}
}

func float64PtrInline(v float64) *float64 { return &v }
