package httpapi_test

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/config"
)

func TestBodyCaptureReplayAndRateLimitHeaders(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("x-ratelimit-remaining-requests", "99")
		w.Header().Set("x-ratelimit-reset-requests", "12s")
		_, _ = io.WriteString(w, `{"id":"chatcmpl-1","choices":[{"message":{"role":"assistant","content":"captured answer"}}],"usage":{"prompt_tokens":5,"completion_tokens":3,"total_tokens":8}}`)
	}))
	t.Cleanup(upstream.Close)

	base, token, db := setupServerWithConfig(t, upstream.URL, func(cfg *config.Config) {
		cfg.RelayBodyCaptureMode = "all"
		cfg.RelayBodyCaptureMaxKB = 32
		cfg.RelayBodyCaptureRetentionDays = 7
	})
	body := `{"model":"gpt-test","messages":[{"role":"user","content":"capture this prompt"}]}`
	if _, header := doChat(t, base, token, body, nil); header == nil {
		t.Fatal("no response header")
	}

	// Find the log row that was just written and tag it with a session key.
	var logID int64
	if err := db.QueryRow("SELECT id FROM proxy_logs ORDER BY id DESC LIMIT 1").Scan(&logID); err != nil {
		t.Fatalf("latest proxy_log id: %v", err)
	}
	if _, err := db.Exec("UPDATE proxy_logs SET session_key = ? WHERE id = ?", "sess-test", logID); err != nil {
		t.Fatalf("tag session: %v", err)
	}

	// Admin body endpoint returns the captured request/response pair.
	req, _ := http.NewRequest(http.MethodGet, base+"/admin/proxy-logs/"+itoa64(logID)+"/body", nil)
	req.Header.Set("Authorization", "Bearer admin-secret")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("get body: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("body endpoint status=%d raw=%s", resp.StatusCode, raw)
	}
	if !strings.Contains(string(raw), "capture this prompt") || !strings.Contains(string(raw), "captured answer") {
		t.Fatalf("captured body missing prompt/answer: %s", raw)
	}

	// Diagnostic replay re-sends the captured request through routing.
	req, _ = http.NewRequest(http.MethodPost, base+"/admin/proxy-logs/"+itoa64(logID)+"/replay", nil)
	req.Header.Set("Authorization", "Bearer admin-secret")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("replay status=%d raw=%s", resp.StatusCode, raw)
	}
	if !strings.Contains(string(raw), "captured answer") {
		t.Fatalf("replay body missing upstream answer: %s", raw)
	}

	// Observed rate-limit headers are exposed per channel/model.
	req, _ = http.NewRequest(http.MethodGet, base+"/admin/rate-limits", nil)
	req.Header.Set("Authorization", "Bearer admin-secret")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("rate limits: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("rate-limits status=%d raw=%s", resp.StatusCode, raw)
	}
	var rl struct {
		Items []struct {
			ChannelID         int64  `json:"channel_id"`
			Model             string `json:"model"`
			RemainingRequests string `json:"remaining_requests"`
			ResetRequests     string `json:"reset_requests"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &rl); err != nil {
		t.Fatalf("rate-limits json: %v", err)
	}
	if len(rl.Items) == 0 || rl.Items[0].RemainingRequests != "99" || rl.Items[0].ResetRequests != "12s" {
		t.Fatalf("unexpected rate-limit snapshots: %+v", rl.Items)
	}

	// Sessions rollup sees the tagged session with its token totals.
	req, _ = http.NewRequest(http.MethodGet, base+"/admin/sessions?q=sess-test", nil)
	req.Header.Set("Authorization", "Bearer admin-secret")
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("sessions: %v", err)
	}
	raw, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("sessions status=%d raw=%s", resp.StatusCode, raw)
	}
	var sessions struct {
		Total int `json:"total"`
		Items []struct {
			SessionKey   string `json:"session_key"`
			RequestCount int    `json:"request_count"`
			TotalTokens  int64  `json:"total_tokens"`
		} `json:"items"`
	}
	if err := json.Unmarshal(raw, &sessions); err != nil {
		t.Fatalf("sessions json: %v", err)
	}
	if sessions.Total != 1 || len(sessions.Items) != 1 || sessions.Items[0].SessionKey != "sess-test" || sessions.Items[0].TotalTokens != 8 {
		t.Fatalf("unexpected sessions payload: %s", raw)
	}
}

func itoa64(n int64) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
