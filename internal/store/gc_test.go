package store_test

import (
	"strings"
	"testing"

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
