package store_test

import (
	"testing"
	"time"
)

// TestPruneSiteProbeDropsStaleExternalSnapshot pins the v4.34 fix: the live
// third-party snapshot table is refreshed in place, so a source that stops
// answering (e.g. a long 403 backoff) would leave its last rows behind still
// labelled fresh. Rows whose last collection is past the retention window are
// dropped, fresh ones are kept.
func TestPruneSiteProbeDropsStaleExternalSnapshot(t *testing.T) {
	db := openTestDB(t)
	oldCollected := time.Now().UTC().AddDate(0, 0, -30).Format("2006-01-02 15:04:05")
	if _, err := db.Exec(`INSERT INTO site_probe_external(source, site_id, raw_model, acquisition_state, observed_at, collected_at) VALUES('watchbot', 35, 'stale-model', 'fresh', ?, ?)`, oldCollected, oldCollected); err != nil {
		t.Fatal(err)
	}
	freshCollected := time.Now().UTC().Format("2006-01-02 15:04:05")
	if _, err := db.Exec(`INSERT INTO site_probe_external(source, site_id, raw_model, acquisition_state, observed_at, collected_at) VALUES('watchbot', 35, 'fresh-model', 'fresh', ?, ?)`, freshCollected, freshCollected); err != nil {
		t.Fatal(err)
	}

	if _, _, err := db.PruneSiteProbe(7); err != nil {
		t.Fatal(err)
	}
	var stale, fresh int
	if err := db.QueryRow(`SELECT COUNT(*) FROM site_probe_external WHERE raw_model = 'stale-model'`).Scan(&stale); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM site_probe_external WHERE raw_model = 'fresh-model'`).Scan(&fresh); err != nil {
		t.Fatal(err)
	}
	if stale != 0 || fresh != 1 {
		t.Fatalf("external snapshots after prune: stale=%d fresh=%d, want 0 and 1", stale, fresh)
	}
}
