package store

import (
	"testing"
	"time"
)

// TestCompactLegacyHealthSweepJobRunsSQL pins the v4.25 cleanup migration
// semantics: legacy per-probe health_sweep rows (summary = channel_id/state)
// are dropped, aggregated rows and other jobs are kept.
func TestCompactLegacyHealthSweepJobRunsSQL(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()

	if err := db.RecordJobRun("health_sweep", now, 1, nil, map[string]any{"channel_id": int64(29), "state": "error"}); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordJobRun("health_sweep", now, 1, nil, map[string]any{
		"probed":      23,
		"operational": 22,
		"error":       1,
		"failures":    []map[string]any{{"channel_id": int64(29), "state": "error", "error": "invalid_payload"}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordJobRun("db_gc", now, 1, nil, nil); err != nil {
		t.Fatal(err)
	}

	if _, err := db.Exec(`DELETE FROM job_runs
WHERE job = 'health_sweep'
  AND summary_json LIKE '%"channel_id"%'
  AND summary_json NOT LIKE '%"probed"%'`); err != nil {
		t.Fatal(err)
	}

	var health int
	if err := db.QueryRow(`SELECT COUNT(*) FROM job_runs WHERE job = 'health_sweep'`).Scan(&health); err != nil {
		t.Fatal(err)
	}
	if health != 1 {
		t.Fatalf("health_sweep rows after compact = %d, want 1 (only aggregated)", health)
	}
	var other int
	if err := db.QueryRow(`SELECT COUNT(*) FROM job_runs WHERE job = 'db_gc'`).Scan(&other); err != nil {
		t.Fatal(err)
	}
	if other != 1 {
		t.Fatalf("db_gc rows after compact = %d, want 1", other)
	}
}
