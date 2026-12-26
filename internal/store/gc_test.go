package store_test

import (
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// TestGCDeletesOrphansAndKeepsValidRows verifies orphan cleanup across the
// FK-bearing tables and that valid rows survive.
func TestGCDeletesOrphansAndKeepsValidRows(t *testing.T) {
	db := openTestDB(t)
	// FK off so orphan rows can exist (they arise from backups/restores or
	// older versions that did not enforce FKs); GC must sweep them.
	if _, err := db.Exec(`PRAGMA foreign_keys = OFF`); err != nil {
		t.Fatal(err)
	}
	site, err := db.Site.Create(&domain.Site{Name: "gc-site", BaseURL: "http://example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.Create(&domain.Channel{
		SiteID: ptr(site), Name: "gc-ch", BaseURL: "http://gc.example.com",
		TypeHint: "openai-compatible", Status: domain.StatusEnabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "gc-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.RouteMember.Create(&domain.RouteMember{RouteID: routeID, ChannelID: ch, Priority: 1, Weight: 100, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	// Orphans pointing at deleted parents (direct SQL: FK is off).
	if _, err := db.Exec(`INSERT INTO route_members (route_id, channel_id, priority, weight, enabled, cooldown_until, created_at, updated_at) VALUES (9999, 9999, 1, 100, 1, '', '', '')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, route_id, model, status, created_at) VALUES ('orphan-log', 9999, 9999, 'x', 200, datetime('now'))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO channel_health_history (channel_id, ok, latency_ms, verdict, probed_at) VALUES (9999, 0, 5, 'timeout', datetime('now'))`); err != nil {
		t.Fatal(err)
	}

	res, err := db.GC()
	if err != nil {
		t.Fatal(err)
	}
	if res.RouteMembers < 1 {
		t.Fatalf("route_members deleted = %d, want >= 1", res.RouteMembers)
	}
	if res.ProxyLogs != 1 {
		t.Fatalf("proxy_logs deleted = %d, want 1", res.ProxyLogs)
	}
	if res.HealthHistory != 1 {
		t.Fatalf("health_history deleted = %d, want 1", res.HealthHistory)
	}
	// Valid rows survive.
	members, err := db.RouteMember.ListByRoute(routeID)
	if err != nil || len(members) != 1 {
		t.Fatalf("valid member lost: %v %v", members, err)
	}
}

// TestGCVacuumThreshold verifies VACUUM only fires above the freelist
// threshold and reports freed bytes.
func TestGCVacuumThreshold(t *testing.T) {
	db := openTestDB(t)
	// Churn: create + delete rows to build a freelist. proxy_logs rows carry
	// a 2KB error payload so deletion frees many pages.
	payload := strings.Repeat("x", 2048)
	for i := 0; i < 600; i++ {
		if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, route_id, model, status, error_brief, created_at) VALUES (?, 1, 1, 'churn', 500, ?, datetime('now'))`, "churn-"+itoa(i), payload); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 600; i++ {
		if _, err := db.Exec(`DELETE FROM proxy_logs WHERE request_id = ?`, "churn-"+itoa(i)); err != nil {
			t.Fatal(err)
		}
	}
	res, err := db.GC()
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("freelist=%d page_size=%d vacuumed=%v freed=%d", res.FreelistPages, res.PageSize, res.Vacuumed, res.VacuumFreedBytes)
	// 600 deleted rows with 2KB payloads free well over the 256-page
	// threshold; VACUUM must have run and compacted the file.
	if !res.Vacuumed {
		t.Fatalf("expected vacuum, freelist=%d", res.FreelistPages)
	}
	if res.FreelistPages > 64 {
		t.Fatalf("freelist after vacuum = %d, want small", res.FreelistPages)
	}
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	digits := []byte{}
	for v > 0 {
		digits = append([]byte{byte('0' + v%10)}, digits...)
		v /= 10
	}
	return string(digits)
}

// TestGCDeletesOrphanedProxyLogBodies verifies captured bodies do not outlive
// their proxy_logs row: deleting a channel makes GC drop its logs, and the
// bodies attached to those logs must go with them. A body with log_id = 0 is a
// pre-routing capture (no log row by design) and must survive until the
// time-based retention prune, as must a body whose log row still exists.
func TestGCDeletesOrphanedProxyLogBodies(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`PRAGMA foreign_keys = OFF`); err != nil {
		t.Fatal(err)
	}
	site, err := db.Site.Create(&domain.Site{Name: "gc-body", BaseURL: "http://body.example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.Create(&domain.Channel{SiteID: ptr(site), Name: "gc-body-ch", BaseURL: "http://body.example.com", TypeHint: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, route_id, model, status, created_at) VALUES ('keep-log', ?, 0, 'm', 200, datetime('now'))`, ch); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, route_id, model, status, created_at) VALUES ('orphan-log', 9999, 0, 'm', 200, datetime('now'))`); err != nil {
		t.Fatal(err)
	}
	var keepLogID, orphanLogID int64
	if err := db.QueryRow(`SELECT id FROM proxy_logs WHERE request_id='keep-log'`).Scan(&keepLogID); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT id FROM proxy_logs WHERE request_id='orphan-log'`).Scan(&orphanLogID); err != nil {
		t.Fatal(err)
	}
	for _, body := range []*store.ProxyLogBody{
		{LogID: keepLogID, RequestID: "keep-log", RequestBody: "keep-req", ResponseBody: "keep-resp"},
		{LogID: orphanLogID, RequestID: "orphan-log", RequestBody: "orphan-req", ResponseBody: "orphan-resp"},
		{LogID: 0, RequestID: "", RequestBody: "pre-routing-req", ResponseBody: "pre-routing-resp"},
	} {
		if _, err := db.ProxyLog.InsertBody(body); err != nil {
			t.Fatal(err)
		}
	}

	res, err := db.GC()
	if err != nil {
		t.Fatal(err)
	}
	if res.ProxyLogs != 1 {
		t.Fatalf("proxy_logs deleted = %d, want 1", res.ProxyLogs)
	}
	if res.ProxyLogBodies != 1 {
		t.Fatalf("proxy_log_bodies deleted = %d, want 1 (the orphaned body)", res.ProxyLogBodies)
	}
	var remaining int
	if err := db.QueryRow(`SELECT COUNT(*) FROM proxy_log_bodies`).Scan(&remaining); err != nil {
		t.Fatal(err)
	}
	if remaining != 2 {
		t.Fatalf("proxy_log_bodies remaining = %d, want 2 (kept + pre-routing)", remaining)
	}
	if b, err := db.ProxyLog.GetBodyByLogID(keepLogID); err != nil || b == nil {
		t.Fatalf("kept body lost: %v %v", b, err)
	}
	if b, err := db.ProxyLog.GetBodyByLogID(orphanLogID); err != nil || b != nil {
		t.Fatalf("orphan body still present: %v %v", b, err)
	}
	// Second pass is a no-op.
	if res2, err := db.GC(); err != nil {
		t.Fatal(err)
	} else if res2.ProxyLogBodies != 0 {
		t.Fatalf("second GC deleted %d bodies, want 0", res2.ProxyLogBodies)
	}
}

// TestGCRepairsFailoverChainAfterChannelDelete covers a data-integrity hole:
// when a request failed over onto a channel that was later deleted, GC removed
// that channel's surviving proxy_logs row, leaving every earlier attempt marked
// merged-away — so the request vanished from the console (which lists only
// survivors) and its merged_into pointers dangled. GC must promote the
// highest-id remaining attempt back to survivor and re-point the rest.
func TestGCRepairsFailoverChainAfterChannelDelete(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`PRAGMA foreign_keys = OFF`); err != nil {
		t.Fatal(err)
	}
	site, err := db.Site.Create(&domain.Site{Name: "gc-fo", BaseURL: "http://fo.example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.Create(&domain.Channel{SiteID: ptr(site), Name: "gc-fo-ch", BaseURL: "http://fo.example.com", TypeHint: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	// Attempt 1 failed on a live channel; attempt 2 landed (survivor) on a
	// channel whose id no longer exists, as if that channel was deleted.
	recordAttempt(t, db, &domain.ProxyLog{RequestID: "req-gc-fo", ChannelID: ch, Model: "m", Status: 502, ErrorBrief: "upstream_5xx"})
	if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, route_id, model, status, created_at) VALUES ('req-gc-fo', 9999, 0, 'm', 200, datetime('now'))`); err != nil {
		t.Fatal(err)
	}
	var keepID int64
	if err := db.QueryRow(`SELECT id FROM proxy_logs WHERE request_id='req-gc-fo' AND channel_id=9999`).Scan(&keepID); err != nil {
		t.Fatal(err)
	}
	if err := db.ProxyLog.MarkSuperseded("req-gc-fo", keepID); err != nil {
		t.Fatal(err)
	}
	var surv int
	if err := db.QueryRow(`SELECT COUNT(*) FROM proxy_logs WHERE request_id='req-gc-fo' AND merged_into IS NULL`).Scan(&surv); err != nil {
		t.Fatal(err)
	}
	if surv != 1 {
		t.Fatalf("survivors before GC = %d, want 1", surv)
	}

	res, err := db.GC()
	if err != nil {
		t.Fatal(err)
	}
	if res.ProxyLogs != 1 {
		t.Fatalf("proxy_logs deleted = %d, want 1 (the orphaned survivor)", res.ProxyLogs)
	}
	if res.ProxyLogMergeRepairs < 1 {
		t.Fatalf("merge repairs = %d, want >= 1", res.ProxyLogMergeRepairs)
	}
	// The request must be visible again as a single, final-hop row.
	rows, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 50})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].RequestID != "req-gc-fo" {
		t.Fatalf("rows after GC = %+v, want the repaired request back", rows)
	}
	if len(rows[0].Attempts) != 1 || !rows[0].Attempts[0].Final {
		t.Fatalf("repaired chain = %+v, want exactly one final hop", rows[0].Attempts)
	}
	var dangling int
	if err := db.QueryRow(`SELECT COUNT(*) FROM proxy_logs a WHERE a.merged_into IS NOT NULL AND NOT EXISTS (SELECT 1 FROM proxy_logs b WHERE b.id = a.merged_into)`).Scan(&dangling); err != nil {
		t.Fatal(err)
	}
	if dangling != 0 {
		t.Fatalf("dangling merge pointers = %d, want 0", dangling)
	}
}

// TestGCMarksPromotedFailoverRowDeliveredElsewhere is the follow-up to
// TestGCRepairsFailoverChainAfterChannelDelete. Repairing the chain keeps the
// request visible, but the row it promotes is the last attempt that failed, so
// the request shows up as an outage for a live channel even though the ledger
// says it was delivered. GC must flag that row as delivered elsewhere instead of
// letting it count as a failure, while leaving a request that really did fail
// alone.
func TestGCMarksPromotedFailoverRowDeliveredElsewhere(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`PRAGMA foreign_keys = OFF`); err != nil {
		t.Fatal(err)
	}
	site, err := db.Site.Create(&domain.Site{Name: "gc-de", BaseURL: "http://de.example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.Create(&domain.Channel{SiteID: ptr(site), Name: "gc-de-ch", BaseURL: "http://de.example.com", TypeHint: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}

	// seedChain builds "attempt 1 failed on the live channel, attempt 2 ended on
	// channel 9999" — the shape GC leaves behind after that channel is deleted.
	seedChain := func(requestID string, firstStatus, finalStatus int) {
		recordAttempt(t, db, &domain.ProxyLog{RequestID: requestID, ChannelID: ch, Model: "m", Status: firstStatus, ErrorBrief: "upstream_5xx"})
		if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, route_id, model, status, created_at) VALUES (?, 9999, 0, 'm', ?, datetime('now'))`, requestID, finalStatus); err != nil {
			t.Fatal(err)
		}
		var keepID int64
		if err := db.QueryRow(`SELECT id FROM proxy_logs WHERE request_id=? AND channel_id=9999`, requestID).Scan(&keepID); err != nil {
			t.Fatal(err)
		}
		if err := db.ProxyLog.MarkSuperseded(requestID, keepID); err != nil {
			t.Fatal(err)
		}
	}
	seedUsage := func(requestID string, status int, outcome string) {
		if _, err := db.Exec(`INSERT INTO usage_records (request_id, downstream_key_id, channel_id, model, status, prompt_tokens, completion_tokens, total_tokens, cost, billing_status, completion_outcome, created_at) VALUES (?, 1, 9999, 'm', ?, 120, 30, 150, 0.01, 'settled', ?, datetime('now'))`, requestID, status, outcome); err != nil {
			t.Fatal(err)
		}
	}

	// Delivered: the answer came from the channel that no longer exists.
	seedChain("req-gc-de-ok", 502, 200)
	seedUsage("req-gc-de-ok", 200, "ok")
	// Genuinely failed: the last attempt is the truth and must stay a failure.
	seedChain("req-gc-de-bad", 503, 502)
	seedUsage("req-gc-de-bad", 502, "failed")

	res, err := db.GC()
	if err != nil {
		t.Fatal(err)
	}
	if res.ProxyLogDeliveryRecoveries != 1 {
		t.Fatalf("delivery recoveries = %d, want 1", res.ProxyLogDeliveryRecoveries)
	}

	var status int
	var outcome string
	if err := db.QueryRow(`SELECT status, COALESCE(completion_outcome,'') FROM proxy_logs WHERE request_id='req-gc-de-ok' AND merged_into IS NULL`).Scan(&status, &outcome); err != nil {
		t.Fatal(err)
	}
	if status != 502 || outcome != "delivered_elsewhere" {
		t.Fatalf("recovered row = status %d outcome %q, want 502/delivered_elsewhere (attempt data must stay true)", status, outcome)
	}
	if err := db.QueryRow(`SELECT COALESCE(completion_outcome,'') FROM proxy_logs WHERE request_id='req-gc-de-bad' AND merged_into IS NULL`).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if outcome == "delivered_elsewhere" {
		t.Fatalf("failed request was relabelled %q", outcome)
	}

	// The delivered request still counts as a request but must never be reported
	// as an outage; the real failure must still be.
	total, failed := db.ProxyLog.FailRate(time.Now().Add(-time.Hour))
	if total != 2 || failed != 1 {
		t.Fatalf("fail rate = %d failed / %d total, want 1 failed / 2 total (delivered request counted, not failed; real failure kept)", failed, total)
	}

	// Idempotent: a second pass has nothing left to relabel.
	res2, err := db.GC()
	if err != nil {
		t.Fatal(err)
	}
	if res2.ProxyLogDeliveryRecoveries != 0 {
		t.Fatalf("second pass relabelled %d rows, want 0", res2.ProxyLogDeliveryRecoveries)
	}
}

// TestGCKeepsUsageLedgerAfterKeyAndChannelDeletion verifies GC never prunes
// usage_records. The billing ledger has to survive deletion of the downstream
// key or channel it points at; otherwise a key rotation silently rewrites the
// past spend shown in the billing summary while its proxy_logs rows stay put.
func TestGCKeepsUsageLedgerAfterKeyAndChannelDeletion(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`PRAGMA foreign_keys = OFF`); err != nil {
		t.Fatal(err)
	}
	// Orphans: one points at a vanished downstream key, one at a vanished channel.
	if _, err := db.Exec(`INSERT INTO usage_records (request_id, downstream_key_id, channel_id, model, prompt_tokens, completion_tokens, total_tokens, cost, billing_status, created_at) VALUES ('orphan-usage-key', 9999, 1, 'gc-model', 10, 5, 15, 0.0123, 'estimated', datetime('now'))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO usage_records (request_id, downstream_key_id, channel_id, model, prompt_tokens, completion_tokens, total_tokens, cost, billing_status, created_at) VALUES ('orphan-usage-ch', 1, 9999, 'gc-model', 10, 5, 15, 0.0456, 'estimated', datetime('now'))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.GC(); err != nil {
		t.Fatal(err)
	}
	var kept int
	if err := db.QueryRow(`SELECT COUNT(*) FROM usage_records WHERE request_id IN ('orphan-usage-key','orphan-usage-ch')`).Scan(&kept); err != nil {
		t.Fatal(err)
	}
	if kept != 2 {
		t.Fatalf("usage_records kept = %d, want 2 (GC must not prune the billing ledger)", kept)
	}
}

// TestGCDeletesOrphanedDerivedTables verifies GC sweeps derived rows whose
// parent channel/site/credential/user/task vanished. These tables have no
// ON DELETE CASCADE and were previously left behind forever; the valid rows
// (including global rows keyed by id 0) must survive.
func TestGCDeletesOrphanedDerivedTables(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`PRAGMA foreign_keys = OFF`); err != nil {
		t.Fatal(err)
	}
	site, err := db.Site.Create(&domain.Site{Name: "gc-derived", BaseURL: "http://derived.example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.Create(&domain.Channel{SiteID: ptr(site), Name: "gc-derived-ch", BaseURL: "http://derived.example.com", TypeHint: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "gc-derived-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO probe_tasks (id, status, total, max_tokens, concurrency, started_at) VALUES (1, 'done', 1, 16, 1, datetime('now'))`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO team_users (id, username, name, password_hash, role, status, policy_id) VALUES (1, 'gc-user', 'gc', 'x', 'admin', 'active', 0)`); err != nil {
		t.Fatal(err)
	}
	stmts := []string{
		// route_request_outcomes: orphan channel + valid row.
		`INSERT INTO route_request_outcomes (request_id, route_id, channel_id, model, outcome, status) VALUES ('orphan-outcome', 9999, 9999, 'm', 'ok', 200)`,
		`INSERT INTO route_request_outcomes (request_id, route_id, channel_id, model, outcome, status) VALUES ('valid-outcome', ` + itoa(int(routeID)) + `, ` + itoa(int(ch)) + `, 'm', 'ok', 200)`,
		// model_health: orphan channel + valid row.
		`INSERT INTO model_health (channel_id, model, ok, probed_at) VALUES (9999, 'm', 1, datetime('now'))`,
		`INSERT INTO model_health (channel_id, model, ok, probed_at) VALUES (` + itoa(int(ch)) + `, 'm', 1, datetime('now'))`,
		// probe_results: orphan channel and orphan task + valid row.
		`INSERT INTO probe_results (task_id, channel_id, model, ok, probed_at) VALUES (1, 9999, 'm', 1, datetime('now'))`,
		`INSERT INTO probe_results (task_id, channel_id, model, ok, probed_at) VALUES (9999, ` + itoa(int(ch)) + `, 'm', 1, datetime('now'))`,
		`INSERT INTO probe_results (task_id, channel_id, model, ok, probed_at) VALUES (1, ` + itoa(int(ch)) + `, 'm', 1, datetime('now'))`,
		// keepalive_events: orphan credential + valid all-zero row.
		`INSERT INTO keepalive_events (credential_id, site_id, site_name, channel_id, channel_name, model, form, reason, ok, status_code, error, created_at) VALUES (9999, 0, '', 0, '', '', '', '', 1, 200, '', datetime('now'))`,
		`INSERT INTO keepalive_events (credential_id, site_id, site_name, channel_id, channel_name, model, form, reason, ok, status_code, error, created_at) VALUES (0, 0, '', 0, '', '', '', '', 1, 200, '', datetime('now'))`,
		// finance_snapshots: orphan channel.
		`INSERT INTO finance_snapshots (channel_id, observed_at, payload) VALUES (9999, datetime('now'), '{}')`,
		// site_probe_external / history: orphan site + valid site.
		`INSERT INTO site_probe_external (source, site_id, site_name, site_host, raw_model, group_name, ratio, avg_latency_ms, first_token_ms, tokens_per_second, service_state, acquisition_state, observed_at, collected_at, checked_at, request_count, success_count, failure_count) VALUES ('x', 9999, 'n', 'h', 'm', 'g', 1, 10, 5, 2, 'ok', 'ok', datetime('now'), datetime('now'), datetime('now'), 1, 1, 0)`,
		`INSERT INTO site_probe_external (source, site_id, site_name, site_host, raw_model, group_name, ratio, avg_latency_ms, first_token_ms, tokens_per_second, service_state, acquisition_state, observed_at, collected_at, checked_at, request_count, success_count, failure_count) VALUES ('x', ` + itoa(int(site)) + `, 'n', 'h', 'm', 'g', 1, 10, 5, 2, 'ok', 'ok', datetime('now'), datetime('now'), datetime('now'), 1, 1, 0)`,
		`INSERT INTO site_probe_external_history (site_id, source, raw_model, group_name, ratio, request_count, success_count, failure_count, observed_at, collected_at, bucket_at) VALUES (9999, 'x', 'm', 'g', 1, 1, 1, 0, datetime('now'), datetime('now'), datetime('now'))`,
		`INSERT INTO site_probe_external_history (site_id, source, raw_model, group_name, ratio, request_count, success_count, failure_count, observed_at, collected_at, bucket_at) VALUES (` + itoa(int(site)) + `, 'x', 'm', 'g', 1, 1, 1, 0, datetime('now'), datetime('now'), datetime('now'))`,
		// site_announcements: orphan site + valid site.
		`INSERT INTO site_announcements (site_id, upstream_id, content, extra, kind, published_at, first_seen_at, fetched_at) VALUES (9999, 'u1', 'c', '', '', '', datetime('now'), datetime('now'))`,
		`INSERT INTO site_announcements (site_id, upstream_id, content, extra, kind, published_at, first_seen_at, fetched_at) VALUES (` + itoa(int(site)) + `, 'u2', 'c', '', '', '', datetime('now'), datetime('now'))`,
		// price_quotes: orphan site + global (site_id=0) quote.
		`INSERT INTO price_quotes (scope_key, source, purpose, model, site_id, account_id, upstream_group, observed_at, expires_at, payload) VALUES ('o', 's', 'p', 'm', 9999, 0, '', datetime('now'), datetime('now','+1 day'), '{}')`,
		`INSERT INTO price_quotes (scope_key, source, purpose, model, site_id, account_id, upstream_group, observed_at, expires_at, payload) VALUES ('g', 's', 'p', 'm', 0, 0, '', datetime('now'), datetime('now','+1 day'), '{}')`,
		// team_requests: orphan user, orphan key, valid zero-key row.
		`INSERT INTO team_requests (user_id, key_id, path, status, latency_ms, created_at) VALUES (9999, 0, '/v1/chat/completions', 200, 5, datetime('now'))`,
		`INSERT INTO team_requests (user_id, key_id, path, status, latency_ms, created_at) VALUES (1, 9999, '/v1/chat/completions', 200, 5, datetime('now'))`,
		`INSERT INTO team_requests (user_id, key_id, path, status, latency_ms, created_at) VALUES (1, 0, '/v1/chat/completions', 200, 5, datetime('now'))`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("seed %q: %v", s, err)
		}
	}
	res, err := db.GC()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int64{
		"route_request_outcomes": 1, "model_health": 1, "probe_results": 2,
		"keepalive_events": 1, "finance_snapshots": 1, "site_probe_external": 1,
		"site_probe_external_history": 1, "orphan_site_announcements": 1,
		"orphan_price_quotes": 1, "team_requests": 2,
	}
	got := map[string]int64{
		"route_request_outcomes": res.RouteOutcomes, "model_health": res.ModelHealth,
		"probe_results": res.ProbeResults, "keepalive_events": res.KeepaliveEvents,
		"finance_snapshots": res.FinanceSnapshots, "site_probe_external": res.SiteProbeExternal,
		"site_probe_external_history": res.SiteProbeExternalHist,
		"orphan_site_announcements":   res.OrphanSiteAnnouncements,
		"orphan_price_quotes":         res.OrphanPriceQuotes, "team_requests": res.TeamRequests,
	}
	for k, w := range want {
		if got[k] != w {
			t.Fatalf("%s deleted = %d, want %d", k, got[k], w)
		}
	}
	for table, wantCount := range map[string]int{
		"route_request_outcomes": 1, "model_health": 1, "probe_results": 1,
		"keepalive_events": 1, "finance_snapshots": 0, "site_probe_external": 1,
		"site_probe_external_history": 1, "site_announcements": 1,
		"price_quotes": 1, "team_requests": 1,
	} {
		var n int
		if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != wantCount {
			t.Fatalf("%s rows after GC = %d, want %d", table, n, wantCount)
		}
	}
}

// TestGCDeletesOrphanedOutputObservations covers the three id-keyed derived
// tables that never cascade with the row they describe. Bulk delete paths
// (site delete, exchange import, model-alias rewrite) drop routes and members
// with plain SQL and skip the admin handlers that purge these, so GC has to
// catch them: a leftover cap would steer a brand-new channel that reuses the
// same rowid, and a leftover verdict would make a new member look already
// acceptance-checked.
func TestGCDeletesOrphanedOutputObservations(t *testing.T) {
	db := openTestDB(t)
	if _, err := db.Exec(`PRAGMA foreign_keys = OFF`); err != nil {
		t.Fatal(err)
	}
	site, err := db.Site.Create(&domain.Site{Name: "gc-obs", BaseURL: "http://obs.example.com", Platform: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	ch, err := db.Channel.Create(&domain.Channel{SiteID: ptr(site), Name: "gc-obs-ch", BaseURL: "http://obs.example.com", TypeHint: "openai-compatible", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "gc-obs-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	memberID, err := db.RouteMember.Create(&domain.RouteMember{RouteID: routeID, ChannelID: ch, Priority: 1, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	stmts := []string{
		// channel_output_caps: orphan channel + valid row.
		`INSERT INTO channel_output_caps (channel_id, model, cap_tokens, source, observations, first_seen, last_seen) VALUES (9999, 'm', 100, 'relay', 1, 'x', 'x')`,
		`INSERT INTO channel_output_caps (channel_id, model, cap_tokens, source, observations, first_seen, last_seen) VALUES (` + itoa(int(ch)) + `, 'm', 100, 'relay', 1, 'x', 'x')`,
		// member_output_acceptance: orphan member, orphan member+channel, valid row.
		`INSERT INTO member_output_acceptance (member_id, channel_id, route_id, model, ok, detail, checked_at) VALUES (9999, 0, 0, 'm', 1, '', 'x')`,
		`INSERT INTO member_output_acceptance (member_id, channel_id, route_id, model, ok, detail, checked_at) VALUES (9998, 9999, 0, 'm', 1, '', 'x')`,
		`INSERT INTO member_output_acceptance (member_id, channel_id, route_id, model, ok, detail, checked_at) VALUES (` + itoa(int(memberID)) + `, ` + itoa(int(ch)) + `, ` + itoa(int(routeID)) + `, 'm', 1, '', 'x')`,
		// discovery_shrink_streaks: orphan channel + valid row.
		`INSERT INTO discovery_shrink_streaks (channel_id, streak, updated_at) VALUES (9999, 2, 'x')`,
		`INSERT INTO discovery_shrink_streaks (channel_id, streak, updated_at) VALUES (` + itoa(int(ch)) + `, 2, 'x')`,
	}
	for _, s := range stmts {
		if _, err := db.Exec(s); err != nil {
			t.Fatalf("seed %q: %v", s, err)
		}
	}
	res, err := db.GC()
	if err != nil {
		t.Fatal(err)
	}
	deleted := map[string]int64{
		"channel_output_caps":      res.ChannelOutputCaps,
		"member_output_acceptance": res.MemberOutputAcceptance,
		"discovery_shrink_streaks": res.ShrinkStreaks,
	}
	wantDeleted := map[string]int64{
		"channel_output_caps": 1, "member_output_acceptance": 2, "discovery_shrink_streaks": 1,
	}
	for k, w := range wantDeleted {
		if deleted[k] != w {
			t.Fatalf("%s deleted = %d, want %d", k, deleted[k], w)
		}
	}
	for table, wantCount := range map[string]int{
		"channel_output_caps": 1, "member_output_acceptance": 1, "discovery_shrink_streaks": 1,
	} {
		var n int
		if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != wantCount {
			t.Fatalf("%s rows after GC = %d, want %d", table, n, wantCount)
		}
	}
}
