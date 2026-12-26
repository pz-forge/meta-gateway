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
	// Promoted failover row from a deleted channel. The request itself was
	// delivered elsewhere, so it is one request here — but the attempt on this
	// channel really did get a 429. Channel-level views (this card, the fail-rate
	// column, the availability ratio) must all count it; only request-level
	// screens skip it. Exempting it here made one page disagree with itself.
	seed("r-delivered-elsewhere", 429, deliveredElsewhereOutcome, "upstream_status_429", "")

	items, err := db.ChannelModelDiagnostics(77, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("got %d model rows, want 1", len(items))
	}
	it := items[0]
	if it.Requests != 6 {
		t.Fatalf("requests = %d, want 6", it.Requests)
	}
	if it.StreamInterruptions != 0 {
		t.Fatalf("stream_interruptions = %d, want 0 (client canceled is not an upstream interrupt)", it.StreamInterruptions)
	}
	if it.Errors != 2 {
		t.Fatalf("errors = %d, want 2 (the 502 and the failover attempt's 429)", it.Errors)
	}
	if it.RateLimited != 1 {
		t.Fatalf("rate_limited = %d, want 1 (the failover attempt's 429 is throttling, not a hard error)", it.RateLimited)
	}
	if it.LastErrorBrief != "upstream_status_429" {
		t.Fatalf("last_error_brief = %q, want upstream_status_429 (newest real error on this channel)", it.LastErrorBrief)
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

// TestChannelDiagnosticsLatencyPercentilesIgnoreErrors: percentiles must
// describe successful responses only. Production data had channel 32's
// non-stream P95 inflated to 60001ms by a single 60s transport timeout (real
// successful P95 28568ms), and channel 14 showing a P95 built from one 429
// with zero successful samples. Error/canceled rows still count as
// requests/errors, they just must not feed the latency buckets.
func TestChannelDiagnosticsLatencyPercentilesIgnoreErrors(t *testing.T) {
	db := openDiagTestDB(t)
	seed := func(req string, stream, status int, outcome string, firstByte, totalMs, latencyMs int) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO proxy_logs
			(request_id, channel_id, model, status, completion_outcome, stream, first_byte_ms, total_ms, latency_ms, created_at)
			VALUES (?, 81, 'lat-model', ?, ?, ?, ?, ?, ?, datetime('now'))`,
			req, status, outcome, stream, firstByte, totalMs, latencyMs); err != nil {
			t.Fatal(err)
		}
	}
	// Successful non-stream samples: 100/200/300/400 -> P95 400.
	for i, ms := range []int{100, 200, 300, 400} {
		seed("ok-ns-"+string(rune('a'+i)), 0, 200, "ok", 0, ms, ms)
	}
	// Noisy rows that must not be sampled: 60s transport timeout, a canceled
	// request, and a fast client error.
	seed("err-500", 0, 500, "failed", 0, 0, 60000)
	seed("err-cancel", 0, 499, "canceled", 0, 24000, 24000)
	seed("err-400", 0, 400, "failed", 0, 5, 5)

	// Successful stream samples: 100/200/300 -> P95 300, P50 200.
	for i, ms := range []int{100, 200, 300} {
		seed("ok-st-"+string(rune('a'+i)), 1, 200, "ok", ms, ms, ms)
	}
	seed("err-stream", 1, 500, "failed", 9000, 9000, 9000)

	items, err := db.ChannelModelDiagnostics(81, 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("got %d model rows, want 1", len(items))
	}
	it := items[0]
	if it.NonStreamP95Ms != 400 {
		t.Fatalf("non_stream_p95_ms = %d, want 400 (errors must not feed latency percentiles)", it.NonStreamP95Ms)
	}
	if it.FirstByteP95Ms != 300 {
		t.Fatalf("first_byte_p95_ms = %d, want 300", it.FirstByteP95Ms)
	}
	if it.FirstByteP50Ms != 200 {
		t.Fatalf("first_byte_p50_ms = %d, want 200", it.FirstByteP50Ms)
	}
	if it.Errors != 2 {
		t.Fatalf("errors = %d, want 2 (the two 500s; 499/400 are client noise)", it.Errors)
	}
	if it.Requests != 11 {
		t.Fatalf("requests = %d, want 11", it.Requests)
	}
}
