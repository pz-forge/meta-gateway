package store

import (
	"testing"
)

func openDiagTestDB(t *testing.T) *DB {
	t.Helper()
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestChannelDiagnosticsIgnoresClientNoise verifies the diagnostics card only
// counts genuine channel faults: client cancellations (outcome canceled) and
// malformed-client responses (400/422) must not inflate errors or become
// last_error_brief.
func TestChannelDiagnosticsIgnoresClientNoise(t *testing.T) {
	db := openDiagTestDB(t)
	seed := func(req string, status int, outcome, brief, detail string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, model, status, completion_outcome, error_brief, error_detail, created_at) VALUES (?, 77, 'm', ?, ?, ?, ?, datetime('now'))`, req, status, outcome, brief, detail); err != nil {
			t.Fatal(err)
		}
	}
	seed("r-cancel", 499, "canceled", "client_canceled", "")
	seed("r-cancel-stream", 499, "canceled", "stream_interrupted", "proxy: stream closed before first byte: context canceled")
	seed("r-400", 400, "failed", "invalid_request", "")
	seed("r-502", 502, "failed", "upstream_status_502", "")
	seed("r-ok", 200, "ok", "", "")

	items, err := db.ChannelModelDiagnostics(77, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("got %d model rows, want 1", len(items))
	}
	it := items[0]
	if it.Requests != 5 {
		t.Fatalf("requests = %d, want 5", it.Requests)
	}
	if it.StreamInterruptions != 0 {
		t.Fatalf("stream_interruptions = %d, want 0 (client canceled is not an upstream interrupt)", it.StreamInterruptions)
	}
	if it.Errors != 1 {
		t.Fatalf("errors = %d, want 1 (only the 502)", it.Errors)
	}
	if it.LastErrorBrief != "upstream_status_502" {
		t.Fatalf("last_error_brief = %q, want upstream_status_502", it.LastErrorBrief)
	}
}

// TestChannelDiagnosticsCountsRateLimited separates upstream 429 rate limiting
// from hard errors so the diagnostics card can show how much of a channel's
// failure count is just throttling.
func TestChannelDiagnosticsCountsRateLimited(t *testing.T) {
	db := openDiagTestDB(t)
	seed := func(req string, status int, brief string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, model, status, completion_outcome, error_brief, created_at) VALUES (?, 79, 'rl-model', ?, 'failed', ?, datetime('now'))`, req, status, brief); err != nil {
			t.Fatal(err)
		}
	}
	seed("r-429", 429, "upstream_status_429")
	seed("r-429-b", 429, "")
	seed("r-502", 502, "upstream_status_502")

	items, err := db.ChannelModelDiagnostics(79, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("got %d model rows, want 1", len(items))
	}
	it := items[0]
	if it.Errors != 3 {
		t.Fatalf("errors = %d, want 3", it.Errors)
	}
	if it.RateLimited != 2 {
		t.Fatalf("rate_limited = %d, want 2", it.RateLimited)
	}
}

// TestChannelDiagnosticsCountsPostFirstByteStreamFailures: a 2xx stream that
// breaks after the client already received text now carries an error_brief
// (stream_interrupted for silent truncation, stream_error_frame for an upstream
// error frame). Both must land in the stream-interruptions bucket instead of
// only inflating Errors with no classification.
func TestChannelDiagnosticsCountsPostFirstByteStreamFailures(t *testing.T) {
	db := openDiagTestDB(t)
	seed := func(req, brief string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, model, status, completion_outcome, error_brief, created_at) VALUES (?, 80, 's-model', 200, 'failed', ?, datetime('now'))`, req, brief); err != nil {
			t.Fatal(err)
		}
	}
	seed("r-trunc", "stream_interrupted")
	seed("r-frame", "stream_error_frame")

	items, err := db.ChannelModelDiagnostics(80, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("got %d model rows, want 1", len(items))
	}
	it := items[0]
	if it.Errors != 2 {
		t.Fatalf("errors = %d, want 2", it.Errors)
	}
	if it.StreamInterruptions != 2 {
		t.Fatalf("stream_interruptions = %d, want 2", it.StreamInterruptions)
	}
	if it.LastErrorBrief != "stream_error_frame" {
		t.Fatalf("last_error_brief = %q, want stream_error_frame", it.LastErrorBrief)
	}
}

// TestChannelDiagnosticsReadsNewestRows proves the sampling cap keeps the most
// recent rows for a channel instead of the oldest: with the cap lowered to 3
// and three older successes plus one fresh failure, the failure must still show
// up. Before the fix the query was ORDER BY id ASC, so the new failure fell
// outside the cap and the card reported zero errors.
func TestChannelDiagnosticsReadsNewestRows(t *testing.T) {
	db := openDiagTestDB(t)
	oldLimit := channelDiagnosticsRowLimit
	channelDiagnosticsRowLimit = 3
	t.Cleanup(func() { channelDiagnosticsRowLimit = oldLimit })

	for i := 0; i < 3; i++ {
		if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, model, status, completion_outcome, created_at)
			VALUES (?, 78, 'bulk-model', 200, 'ok', datetime('now','-2 days'))`, "old-"+string(rune('a'+i))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, model, status, completion_outcome, error_brief, created_at) VALUES ('fresh-fail', 78, 'bulk-model', 524, 'failed', 'upstream_status_524', datetime('now'))`); err != nil {
		t.Fatal(err)
	}

	items, err := db.ChannelModelDiagnostics(78, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("got %d model rows, want 1", len(items))
	}
	it := items[0]
	if it.Requests != 3 {
		t.Fatalf("requests = %d, want capped 3", it.Requests)
	}
	if it.Errors != 1 {
		t.Fatalf("errors = %d, want 1 (fresh failure within newest cap)", it.Errors)
	}
	if it.LastErrorBrief != "upstream_status_524" {
		t.Fatalf("last_error_brief = %q, want upstream_status_524", it.LastErrorBrief)
	}
}
