package store

import (
	"testing"
	"time"
)

func TestJobRunsFilteredAndLatestJobRun(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	base := time.Now().UTC()
	if err := db.RecordJobRun("db_gc", base.Add(-2*time.Hour), 10*time.Millisecond, nil, map[string]any{"freed": 1}); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordJobRun("db_gc", base.Add(-time.Hour), 20*time.Millisecond, errBoom{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordJobRun("health_sweep", base.Add(-30*time.Minute), 5*time.Millisecond, nil, map[string]any{"probed": 3}); err != nil {
		t.Fatal(err)
	}

	// Latest single job returns the newest row.
	latest, err := db.LatestJobRun("db_gc")
	if err != nil {
		t.Fatal(err)
	}
	if latest == nil {
		t.Fatal("LatestJobRun(db_gc) = nil, want a run")
	}
	if latest.Status != "failed" || latest.DurationMs != 20 {
		t.Fatalf("LatestJobRun(db_gc) = %+v, want failed/20ms", latest)
	}
	if missing, err := db.LatestJobRun("nope"); err != nil || missing != nil {
		t.Fatalf("LatestJobRun(nope) = %v, %v, want nil, nil", missing, err)
	}

	// Job filter narrows the recent list.
	dbGC, err := db.RecentJobRunsFiltered(JobRunFilter{Job: "db_gc", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(dbGC) != 2 {
		t.Fatalf("db_gc recent len = %d, want 2", len(dbGC))
	}
	for _, run := range dbGC {
		if run.Job != "db_gc" {
			t.Fatalf("job filter leaked %q", run.Job)
		}
	}

	// Status filter narrows the recent list.
	failed, err := db.RecentJobRunsFiltered(JobRunFilter{Status: "failed", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(failed) != 1 || failed[0].Job != "db_gc" {
		t.Fatalf("status=failed recent = %+v, want single db_gc", failed)
	}

	// Combined filters.
	okSweeps, err := db.RecentJobRunsFiltered(JobRunFilter{Job: "health_sweep", Status: "ok", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(okSweeps) != 1 {
		t.Fatalf("health_sweep ok recent len = %d, want 1", len(okSweeps))
	}
}
