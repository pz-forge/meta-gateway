package store_test

import (
	"testing"
)

// TestChannelDiagnosticsIgnoresClientNoise verifies the diagnostics card only
// counts genuine channel faults: client cancellations (outcome canceled) and
// malformed-client responses (400/422) must not inflate errors or become
// last_error_brief.
func TestChannelDiagnosticsIgnoresClientNoise(t *testing.T) {
	db := openTestDB(t)
	seed := func(req string, status int, outcome, brief, detail string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, model, status, completion_outcome, error_brief, error_detail, created_at) VALUES (?, 77, 'm', ?, ?, ?, ?, datetime('now'))`, req, status, outcome, brief, detail); err != nil {
			t.Fatal(err)
		}
	}
	seed("r-cancel", 499, "canceled", "client_canceled", "")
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
	if it.Requests != 4 {
		t.Fatalf("requests = %d, want 4", it.Requests)
	}
	if it.Errors != 1 {
		t.Fatalf("errors = %d, want 1 (only the 502)", it.Errors)
	}
	if it.LastErrorBrief != "upstream_status_502" {
		t.Fatalf("last_error_brief = %q, want upstream_status_502", it.LastErrorBrief)
	}
}

// TestChannelDiagnosticsReadsNewestRows proves the sampling cap keeps the most
// recent 200k rows for a channel instead of the oldest: with 200k old successes
// and one fresh failure, the failure must still show up. Before the fix the
// query was ORDER BY id ASC, so the new failure fell outside the cap and the
// card reported zero errors.
func TestChannelDiagnosticsReadsNewestRows(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM seq WHERE x < 200000)
		INSERT INTO proxy_logs (request_id, channel_id, model, status, completion_outcome, created_at)
		SELECT 'bulk-'||x, 78, 'bulk-model', 200, 'ok', datetime('now','-2 days') FROM seq`); err != nil {
		t.Fatal(err)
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
	if it.Requests != 200000 {
		t.Fatalf("requests = %d, want capped 200000", it.Requests)
	}
	if it.Errors != 1 {
		t.Fatalf("errors = %d, want 1 (fresh failure within newest cap)", it.Errors)
	}
	if it.LastErrorBrief != "upstream_status_524" {
		t.Fatalf("last_error_brief = %q, want upstream_status_524", it.LastErrorBrief)
	}
}
