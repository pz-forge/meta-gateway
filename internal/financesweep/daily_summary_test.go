package financesweep

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/webhook"
)

// The daily summary used to list only channel health. For an operator who
// watches token spend and relies on prompt caching (cached input bills far
// cheaper), a silent cache regression is invisible there until the bill
// arrives. The digest must cover the last 24h and exclude older rows.
func TestDailySummaryIncludesUsageDigest(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
	seed := func(requestID string, prompt, completion, cacheRead, status int, cost float64, createdAt time.Time) {
		t.Helper()
		if _, err := db.Exec(
			`INSERT INTO usage_records (request_id, downstream_key_id, channel_id, model, path, stream,
				prompt_tokens, completion_tokens, total_tokens, cache_read_tokens, status, cost, billing_status, created_at)
			 VALUES (?, 1, 8, 'alias', 'chat/completions', 1, ?, ?, ?, ?, ?, ?, 'estimated', ?)`,
			requestID, prompt, completion, prompt+completion, cacheRead, status, cost,
			createdAt.UTC().Format("2006-01-02 15:04:05"),
		); err != nil {
			t.Fatal(err)
		}
	}
	seed("in-1", 1000, 100, 800, 200, 0.12, now.Add(-2*time.Hour))
	seed("in-2", 500, 50, 0, 500, 0, now.Add(-3*time.Hour))
	seed("old-1", 99999, 9999, 9999, 200, 99, now.Add(-72*time.Hour))

	// usage_records only stores billable requests, so failure counts must come
	// from proxy_logs: one good request, one 502, plus an out-of-window 502.
	seedLog := func(requestID string, status int, brief string, createdAt time.Time) {
		t.Helper()
		if _, err := db.Exec(
			`INSERT INTO proxy_logs (request_id, channel_id, model, status, error_brief, completion_outcome, created_at)
			 VALUES (?, 8, 'alias', ?, ?, ?, ?)`,
			requestID, status, brief, map[bool]string{true: "ok", false: "failed"}[status < 400],
			createdAt.UTC().Format("2006-01-02 15:04:05"),
		); err != nil {
			t.Fatal(err)
		}
	}
	seedLog("log-ok", 200, "", now.Add(-1*time.Hour))
	seedLog("log-bad", 502, "upstream_status_502", now.Add(-2*time.Hour))
	seedLog("log-old", 502, "upstream_status_502", now.Add(-72*time.Hour))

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

	if got.Title != "每日摘要" {
		t.Fatalf("title = %q", got.Title)
	}
	for _, want := range []string{
		"近24小时请求: 2（失败 1）",
		"Token: prompt 1500 · completion 150 · 合计 1650",
		"提示缓存命中: 53.3%（读取 800 tokens）",
		"估算花费: $0.1200",
	} {
		if !strings.Contains(got.Message, want) {
			t.Fatalf("message missing %q:\n%s", want, got.Message)
		}
	}
	if strings.Contains(got.Message, "99999") {
		t.Fatalf("older-than-24h usage leaked into digest:\n%s", got.Message)
	}
}

// With no usage in the window the digest is skipped instead of printing zeros
// or dividing by zero.
func TestDailySummarySkipsUsageDigestWhenEmpty(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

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
	summary.now = func() time.Time { return time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC) }
	summary.runOnce(context.Background())

	if strings.Contains(got.Message, "近24小时请求") || strings.Contains(got.Message, "提示缓存命中") {
		t.Fatalf("empty window should not print a usage digest:\n%s", got.Message)
	}
}

// A restart (every deploy restarts the process) used to reset the ticker and
// resend the "daily" digest immediately, so with frequent deploys it went out
// several times a day. The last send time is persisted in job_runs now.
func TestDailySummaryRestartRespectsSentTimestamp(t *testing.T) {
	cases := []struct {
		name      string
		lastRunAt time.Duration // relative to now; 0 = never
		wantHits  int32
	}{
		{name: "sent 1h ago skips", lastRunAt: -1 * time.Hour, wantHits: 0},
		{name: "sent 25h ago sends", lastRunAt: -25 * time.Hour, wantHits: 1},
		{name: "never sent sends", lastRunAt: 0, wantHits: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := store.OpenTest(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { db.Close() })

			now := time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
			if tc.lastRunAt != 0 {
				if err := db.RecordJobRun(dailySummaryJobName, now.Add(tc.lastRunAt), time.Second, nil, nil); err != nil {
					t.Fatal(err)
				}
			}
			var hits int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&hits, 1)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)

			summary := NewDailySummary(db, webhook.New(server.URL, 0), 24*time.Hour, true)
			summary.now = func() time.Time { return now }
			summary.Start()
			deadline := time.Now().Add(300 * time.Millisecond)
			for time.Now().Before(deadline) && atomic.LoadInt32(&hits) < tc.wantHits {
				time.Sleep(10 * time.Millisecond)
			}
			summary.Stop()

			if got := atomic.LoadInt32(&hits); got != tc.wantHits {
				t.Fatalf("webhook hits = %d, want %d", got, tc.wantHits)
			}
		})
	}
}

// Production boots with ALERT_DAILY_SUMMARY_INTERVAL_SECONDS=0 and gets the
// real interval from the DB through SetAlert shortly after start. That arming
// path must still send the first digest (never sent before) instead of waiting
// a full interval that frequent deploys never reach.
func TestDailySummaryLaterEnableSendsFirstDigest(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	now := time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
	summary := NewDailySummary(db, webhook.New(server.URL, 0), 0, false)
	summary.now = func() time.Time { return now }
	summary.Start()
	time.Sleep(60 * time.Millisecond)
	if got := atomic.LoadInt32(&hits); got != 0 {
		t.Fatalf("disabled digest sent %d times at start", got)
	}

	summary.SetInterval(24 * time.Hour)
	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) && atomic.LoadInt32(&hits) < 1 {
		time.Sleep(10 * time.Millisecond)
	}
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("first digest not sent after interval armed: hits = %d", got)
	}
	// The send was recorded, so a later SetInterval inside the interval must
	// not fire again.
	if err := db.RecordJobRun(dailySummaryJobName, now.Add(-1*time.Minute), time.Second, nil, nil); err != nil {
		t.Fatal(err)
	}
	summary.SetInterval(24 * time.Hour)
	time.Sleep(100 * time.Millisecond)
	summary.Stop()
	if got := atomic.LoadInt32(&hits); got != 1 {
		t.Fatalf("digest re-sent inside interval: hits = %d", got)
	}
}

// A digest attempt that failed to deliver (webhook/Telegram outage) is
// recorded as failed and must be retried after a short backoff instead of
// suppressing the digest for the full interval.
func TestDailySummaryRetriesFailedDeliveryInsteadOfWaitingFullInterval(t *testing.T) {
	now := time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
	seedRun := func(t *testing.T, db *store.DB, started time.Time, runErr error, summary map[string]any) {
		t.Helper()
		if err := db.RecordJobRun(dailySummaryJobName, started, time.Second, runErr, summary); err != nil {
			t.Fatal(err)
		}
	}
	cases := []struct {
		name      string
		seed      func(t *testing.T, db *store.DB)
		wantDueIn time.Duration
	}{
		{
			name: "failed attempt 2m ago waits out backoff",
			seed: func(t *testing.T, db *store.DB) {
				seedRun(t, db, now.Add(-2*time.Minute), errors.New("digest delivery failed"), map[string]any{"sent": false})
			},
			wantDueIn: dailySummaryRetry - 2*time.Minute,
		},
		{
			name: "failed attempt 20m ago is due now",
			seed: func(t *testing.T, db *store.DB) {
				seedRun(t, db, now.Add(-20*time.Minute), errors.New("digest delivery failed"), map[string]any{"sent": false})
			},
			wantDueIn: 0,
		},
		{
			name: "delivered 23h ago stays on daily schedule",
			seed: func(t *testing.T, db *store.DB) {
				seedRun(t, db, now.Add(-23*time.Hour), nil, map[string]any{"sent": true})
			},
			wantDueIn: time.Hour,
		},
		{
			name: "delivered 25h ago then failed 1m ago retries after backoff",
			seed: func(t *testing.T, db *store.DB) {
				seedRun(t, db, now.Add(-25*time.Hour), nil, map[string]any{"sent": true})
				seedRun(t, db, now.Add(-1*time.Minute), errors.New("digest delivery failed"), map[string]any{"sent": false})
			},
			wantDueIn: dailySummaryRetry - time.Minute,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := store.OpenTest(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { db.Close() })
			tc.seed(t, db)

			summary := NewDailySummary(db, webhook.New("http://example.invalid", 0), 24*time.Hour, true)
			summary.now = func() time.Time { return now }
			if got := summary.dueIn(24 * time.Hour); got != tc.wantDueIn {
				t.Fatalf("dueIn = %v, want %v", got, tc.wantDueIn)
			}
		})
	}
}

// When the webhook rejects the digest the run must be recorded as failed
// (visible in /admin/jobs) and the scheduler must arm the retry backoff.
func TestDailySummaryRecordsFailedDeliveryAsFailedJobRun(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	var hits int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&hits, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)

	now := time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
	summary := NewDailySummary(db, webhook.New(server.URL, 0), 24*time.Hour, true)
	summary.now = func() time.Time { return now }
	summary.runOnce(context.Background())

	// The notifier retries a transient 5xx once before giving up.
	if got := atomic.LoadInt32(&hits); got != 2 {
		t.Fatalf("webhook hits = %d, want 2 (initial attempt + one retry)", got)
	}
	runs, err := db.RecentJobRunsFiltered(store.JobRunFilter{Job: dailySummaryJobName, Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 {
		t.Fatalf("job runs = %d, want 1", len(runs))
	}
	if runs[0].Status != "failed" || !strings.Contains(runs[0].Error, "delivery") {
		t.Fatalf("failed run status=%q error=%q, want failed delivery", runs[0].Status, runs[0].Error)
	}
	if !strings.Contains(runs[0].Summary, `"sent":false`) {
		t.Fatalf("summary = %q, want sent:false", runs[0].Summary)
	}
	if got := summary.dueIn(24 * time.Hour); got != dailySummaryRetry {
		t.Fatalf("dueIn after failed delivery = %v, want %v", got, dailySummaryRetry)
	}
}

// With no alert channel configured the digest must not record failed runs in
// a loop; it should simply wait and fire once a channel is configured.
func TestDailySummarySkipsWhenNoDeliveryChannelConfigured(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
	summary := NewDailySummary(db, webhook.New("", 0), 24*time.Hour, true)
	summary.now = func() time.Time { return now }
	if got := summary.dueIn(24 * time.Hour); got != 24*time.Hour {
		t.Fatalf("dueIn without channel = %v, want 24h", got)
	}
	summary.runOnce(context.Background())
	runs, err := db.RecentJobRunsFiltered(store.JobRunFilter{Job: dailySummaryJobName, Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 0 {
		t.Fatalf("unexpected job runs without delivery channel: %d", len(runs))
	}
}

func TestJobRunDelivered(t *testing.T) {
	cases := map[string]bool{
		"":               true,
		`{"sent":true}`:  true,
		`{"sent":false}`: false,
		`{"other":1}`:    true,
		"not-json":       true,
	}
	for summary, want := range cases {
		if got := jobRunDelivered(summary); got != want {
			t.Errorf("jobRunDelivered(%q) = %v, want %v", summary, got, want)
		}
	}
}
