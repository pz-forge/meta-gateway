package store

import (
	"fmt"
	"testing"
	"time"
)

func TestHealthHistoryConsecutiveFailures(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	appendRow := func(ok bool, verdict string) {
		t.Helper()
		if err := db.HealthHistory.Append(1, "probe", ok, 0, verdict, now); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Second)
	}
	appendRow(false, "upstream_failure")
	appendRow(false, "upstream_failure")
	appendRow(true, "")
	if n, err := db.HealthHistory.ConsecutiveFailures(1); err != nil || n != 0 {
		t.Fatalf("after recovery consecutive = %d, %v; want 0", n, err)
	}
	appendRow(false, "upstream_failure")
	appendRow(false, "channel_disabled") // bookkeeping rows are ignored
	if n, err := db.HealthHistory.ConsecutiveFailures(1); err != nil || n != 1 {
		t.Fatalf("consecutive = %d, %v; want 1", n, err)
	}
	appendRow(false, "upstream_status")
	if n, err := db.HealthHistory.ConsecutiveFailures(1); err != nil || n != 2 {
		t.Fatalf("consecutive = %d, %v; want 2", n, err)
	}
}

func TestPruneExpiredPriceQuotesAndStaleAnnouncements(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	insertQuote := func(scopeKey, expiresAt, observedAt string) int64 {
		t.Helper()
		res, err := db.Exec(`INSERT INTO price_quotes(scope_key, source, purpose, model, observed_at, expires_at, payload) VALUES(?, 'catalog', 'chat', 'm', ?, ?, '{}')`,
			scopeKey, observedAt, expiresAt)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := res.LastInsertId()
		return id
	}
	expiredOld := insertQuote("m:expired", now.Add(-24*time.Hour).Format(time.RFC3339), now.Add(-48*time.Hour).Format(time.RFC3339))
	expiredReferenced := insertQuote("m:referenced", now.Add(-24*time.Hour).Format(time.RFC3339), now.Add(-48*time.Hour).Format(time.RFC3339))
	fresh := insertQuote("m:fresh", now.Add(24*time.Hour).Format(time.RFC3339), now.Format(time.RFC3339))
	noExpiry := insertQuote("m:noexpiry", "", now.Add(-72*time.Hour).Format(time.RFC3339))
	if _, err := db.Exec(`INSERT INTO billing_rules(scope, scope_key, revision, payload, updated_at) VALUES('model', 'm:referenced', 1, ?, ?)`,
		fmt.Sprintf(`{"quote_id":%d}`, expiredReferenced), now.Format(time.RFC3339)); err != nil {
		t.Fatal(err)
	}

	staleStamp := now.Add(-120 * 24 * time.Hour).Format(time.RFC3339Nano)
	recentStamp := now.Add(-24 * time.Hour).Format(time.RFC3339Nano)
	insertAnn := func(uid, fetchedAt string) int64 {
		t.Helper()
		res, err := db.Exec(`INSERT INTO site_announcements(site_id, upstream_id, content, published_at, first_seen_at, fetched_at) VALUES(1, ?, 'hi', ?, ?, ?)`,
			uid, fetchedAt, fetchedAt, fetchedAt)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := res.LastInsertId()
		return id
	}
	staleAnn := insertAnn("stale", staleStamp)
	recentAnn := insertAnn("recent", recentStamp)

	deleted, err := db.PruneExpiredPriceQuotes(now)
	if err != nil || deleted != 1 {
		t.Fatalf("prune expired quotes = %d, %v; want 1", deleted, err)
	}
	count := func(table string, id int64) int {
		t.Helper()
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM `+table+` WHERE id = ?`, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	if count("price_quotes", expiredOld) != 0 {
		t.Fatal("expired quote kept")
	}
	if count("price_quotes", expiredReferenced) != 1 || count("price_quotes", fresh) != 1 || count("price_quotes", noExpiry) != 1 {
		t.Fatal("protected/fresh/no-expiry quote wrongly removed")
	}

	stale, err := db.PruneSiteAnnouncements(now.Add(-90 * 24 * time.Hour))
	if err != nil || stale != 1 {
		t.Fatalf("prune announcements = %d, %v; want 1", stale, err)
	}
	if count("site_announcements", staleAnn) != 0 || count("site_announcements", recentAnn) != 1 {
		t.Fatal("announcement retention wrong")
	}

	// GC runs both cleanups and reports them.
	expiredGC := insertQuote("m:expired-gc", now.Add(-time.Hour).Format(time.RFC3339), now.Add(-2*time.Hour).Format(time.RFC3339))
	staleGC := insertAnn("stale-gc", staleStamp)
	res, err := db.GC()
	if err != nil {
		t.Fatalf("gc: %v", err)
	}
	if res.ExpiredPriceQuotes != 1 || res.StaleSiteAnnouncements != 1 {
		t.Fatalf("gc cleanup counts=%d/%d, want 1/1", res.ExpiredPriceQuotes, res.StaleSiteAnnouncements)
	}
	if count("price_quotes", expiredGC) != 0 || count("site_announcements", staleGC) != 0 {
		t.Fatal("gc did not delete stale rows")
	}

}
