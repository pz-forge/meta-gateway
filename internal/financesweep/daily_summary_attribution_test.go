package financesweep

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/webhook"
)

// The digest used to report "request 390, failed 52" with no owner, so the
// operator had no idea which channel or which failure class to look at. The
// fail-rate alert already attaches TopFailBriefs/TopFailingChannels to its
// detail lines; the digest — the one message read every day — did not. These
// two lines are what turn the count into something actionable.
func TestDailySummaryAttributesFailures(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	if _, err := db.Exec(
		`INSERT INTO usage_records (request_id, downstream_key_id, channel_id, model, path, stream,
			prompt_tokens, completion_tokens, total_tokens, cache_read_tokens, status, cost, billing_status, created_at)
		 VALUES ('u-1', 1, 24, 'alma', 'chat/completions', 1, 100, 10, 110, 0, 200, 0.01, 'estimated', ?)`,
		now.Add(-time.Hour).UTC().Format("2006-01-02 15:04:05"),
	); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO channels (id, name, base_url, status) VALUES (24, '大肥鱼', 'https://a.example', 'enabled')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO channels (id, name, base_url, status) VALUES (51, '牛来', 'https://b.example', 'enabled')`); err != nil {
		t.Fatal(err)
	}

	seedLog := func(requestID string, channelID int64, status int, brief string, createdAt time.Time) {
		t.Helper()
		if _, err := db.Exec(
			`INSERT INTO proxy_logs (request_id, channel_id, model, status, error_brief, completion_outcome, created_at)
			 VALUES (?, ?, 'alma', ?, ?, 'failed', ?)`,
			requestID, channelID, status, brief, createdAt.UTC().Format("2006-01-02 15:04:05"),
		); err != nil {
			t.Fatal(err)
		}
	}
	// Two 429s on 大肥鱼 (the real production shape: one channel soaking up the
	// quota errors), one 403 on 牛来, plus an out-of-window failure that must not
	// leak into either ranking.
	seedLog("f-1", 24, 429, "upstream_status_429", now.Add(-1*time.Hour))
	seedLog("f-2", 24, 429, "upstream_status_429", now.Add(-2*time.Hour))
	seedLog("f-3", 51, 403, "account_error", now.Add(-3*time.Hour))
	seedLog("f-old", 51, 403, "account_error", now.Add(-72*time.Hour))

	var got struct {
		Title   string `json:"title"`
		Message string `json:"message"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &got)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	summary := NewDailySummary(db, webhook.New(server.URL, 0), 24*time.Hour, true)
	summary.now = func() time.Time { return now }
	summary.runOnce(context.Background())

	for _, want := range []string{
		"近24小时失败原因 Top3: upstream_status_429 ×2 · account_error ×1",
		"失败最多渠道 Top3: 大肥鱼#24 ×2 · 牛来#51 ×1",
		"近24小时请求: 3（失败 3）",
	} {
		if !strings.Contains(got.Message, want) {
			t.Fatalf("message missing %q:\n%s", want, got.Message)
		}
	}
	if strings.Contains(got.Message, "×3 ·") || strings.Contains(got.Message, "#51 ×2") {
		t.Fatalf("out-of-window failure leaked into the ranking:\n%s", got.Message)
	}
}

// A day with no failures must not print empty "Top3:" lines — an operator
// scanning a clean digest should not have to interpret two blank rankings.
func TestDailySummaryOmitsAttributionWithoutFailures(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	if _, err := db.Exec(
		`INSERT INTO usage_records (request_id, downstream_key_id, channel_id, model, path, stream,
			prompt_tokens, completion_tokens, total_tokens, cache_read_tokens, status, cost, billing_status, created_at)
		 VALUES ('u-ok', 1, 24, 'alma', 'chat/completions', 1, 100, 10, 110, 0, 200, 0.01, 'estimated', ?)`,
		now.Add(-time.Hour).UTC().Format("2006-01-02 15:04:05"),
	); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(
		`INSERT INTO proxy_logs (request_id, channel_id, model, status, completion_outcome, created_at)
		 VALUES ('ok-1', 24, 'alma', 200, 'ok', ?)`,
		now.Add(-time.Hour).UTC().Format("2006-01-02 15:04:05"),
	); err != nil {
		t.Fatal(err)
	}

	var got struct {
		Message string `json:"message"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &got)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	summary := NewDailySummary(db, webhook.New(server.URL, 0), 24*time.Hour, true)
	summary.now = func() time.Time { return now }
	summary.runOnce(context.Background())

	if strings.Contains(got.Message, "失败原因 Top3") || strings.Contains(got.Message, "失败最多渠道 Top3") {
		t.Fatalf("clean digest should not print empty rankings:\n%s", got.Message)
	}
	if !strings.Contains(got.Message, "近24小时请求: 1（失败 0）") {
		t.Fatalf("unexpected request line:\n%s", got.Message)
	}
}
