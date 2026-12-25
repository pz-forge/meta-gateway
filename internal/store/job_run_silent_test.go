package store_test

import (
	"testing"
	"time"
)

// A job that stops being scheduled writes no row at all, so the only way to
// notice it is to ask which jobs used to run and no longer do. Getting the three
// boundaries wrong here produces either a digest that cries wolf about jobs that
// were never configured, or one that stays silent about a backup that stopped
// days ago.
func TestSilentJobs(t *testing.T) {
	db := openTestDB(t)
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	record := func(job string, started time.Time) {
		t.Helper()
		if err := db.RecordJobRun(job, started, time.Second, nil, nil); err != nil {
			t.Fatalf("record %s: %v", job, err)
		}
	}

	record("health_sweep", now.Add(-5*time.Minute))
	record("health_sweep", now.Add(-10*time.Minute))
	record("daily_summary", now.Add(-23*time.Hour))
	record("backup_create", now.Add(-40*time.Hour))
	record("backup_create", now.Add(-64*time.Hour))
	// Outside the lookback window: the job simply never existed as far as this
	// window is concerned, so it must not be reported.
	record("retired_job", now.Add(-20*24*time.Hour))

	silent, err := db.SilentJobs(now, 14*24*time.Hour, 36*time.Hour, 5)
	if err != nil {
		t.Fatalf("silent jobs: %v", err)
	}
	if len(silent) != 1 {
		t.Fatalf("only backup_create should be silent, got %+v", silent)
	}
	if silent[0].Job != "backup_create" {
		t.Fatalf("unexpected job: %+v", silent[0])
	}
	if got := now.Sub(silent[0].LastRunAt); got != 40*time.Hour {
		t.Fatalf("last run age = %v, want 40h", got)
	}

	// Oldest first, and the limit applies.
	record("site_probe", now.Add(-100*time.Hour))
	silent, err = db.SilentJobs(now, 14*24*time.Hour, 36*time.Hour, 5)
	if err != nil {
		t.Fatalf("silent jobs: %v", err)
	}
	if len(silent) != 2 || silent[0].Job != "site_probe" || silent[1].Job != "backup_create" {
		t.Fatalf("expected site_probe then backup_create, got %+v", silent)
	}
	silent, err = db.SilentJobs(now, 14*24*time.Hour, 36*time.Hour, 1)
	if err != nil {
		t.Fatalf("silent jobs with limit: %v", err)
	}
	if len(silent) != 1 || silent[0].Job != "site_probe" {
		t.Fatalf("limit should keep only the oldest, got %+v", silent)
	}

	// A quiet table is a valid answer, not an error.
	if empty, err := db.SilentJobs(now.Add(30*24*time.Hour), 14*24*time.Hour, 36*time.Hour, 5); err != nil {
		t.Fatalf("silent jobs on empty window: %v", err)
	} else if len(empty) != 0 {
		t.Fatalf("expected nothing outside the lookback, got %+v", empty)
	}
}
