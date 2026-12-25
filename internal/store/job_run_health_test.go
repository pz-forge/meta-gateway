package store_test

import (
	"context"
	"errors"
	"testing"
	"time"
)

// The digest reports scheduled-job health, so the aggregation has to separate
// real failures from deploy/shutdown cancellations — mixing them is what made the
// old "failed" status useless in the first place.
func TestJobRunHealthCountsStatusesAndExcludesCanceled(t *testing.T) {
	db := openTestDB(t)
	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	record := func(job string, started time.Time, runErr error) {
		t.Helper()
		if err := db.RecordJobRun(job, started, time.Second, runErr, nil); err != nil {
			t.Fatalf("record %s: %v", job, err)
		}
	}

	record("backup", now.Add(-1*time.Hour), errors.New("disk full"))
	record("backup", now.Add(-2*time.Hour), errors.New("disk full"))
	record("db_gc", now.Add(-1*time.Hour), nil)
	record("discovery_refresh", now.Add(-1*time.Hour), context.Canceled)
	record("db_gc", now.Add(-2*time.Hour), nil)
	// Outside the window: must not be counted at all.
	record("backup", now.Add(-72*time.Hour), errors.New("ancient failure"))

	health, err := db.JobRunHealth(now.Add(-24*time.Hour), 3)
	if err != nil {
		t.Fatalf("job run health: %v", err)
	}
	if health.Total != 5 || health.OK != 2 || health.Failed != 2 || health.Canceled != 1 {
		t.Fatalf("unexpected health: %+v", health)
	}
	if len(health.TopFailed) != 1 {
		t.Fatalf("expected only the failing job to be listed, got %+v", health.TopFailed)
	}
	if health.TopFailed[0].Job != "backup" || health.TopFailed[0].Count != 2 {
		t.Fatalf("expected backup ×2, got %+v", health.TopFailed)
	}
	if health.TopFailed[0].LastAt == "" {
		t.Fatalf("expected a last failure timestamp, got %+v", health.TopFailed[0])
	}
}

func TestJobRunHealthLeavesTopFailedEmptyWhenClean(t *testing.T) {
	db := openTestDB(t)
	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	if err := db.RecordJobRun("db_gc", now.Add(-time.Hour), time.Second, nil, nil); err != nil {
		t.Fatalf("record: %v", err)
	}
	health, err := db.JobRunHealth(now.Add(-24*time.Hour), 3)
	if err != nil {
		t.Fatalf("job run health: %v", err)
	}
	if health.Failed != 0 || len(health.TopFailed) != 0 || health.OK != 1 {
		t.Fatalf("unexpected health: %+v", health)
	}
}

// The limit protects the digest from becoming a wall of names during a broad
// outage (e.g. every job failing after a bad deploy).
func TestJobRunHealthCapsTopFailedAndOrdersByCount(t *testing.T) {
	db := openTestDB(t)
	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		if err := db.RecordJobRun("alert_sweep", now.Add(-time.Duration(i+1)*time.Minute), time.Second, errors.New("boom"), nil); err != nil {
			t.Fatalf("record: %v", err)
		}
	}
	if err := db.RecordJobRun("backup", now.Add(-time.Hour), time.Second, errors.New("boom"), nil); err != nil {
		t.Fatalf("record: %v", err)
	}
	if err := db.RecordJobRun("db_gc", now.Add(-time.Hour), time.Second, errors.New("boom"), nil); err != nil {
		t.Fatalf("record: %v", err)
	}
	health, err := db.JobRunHealth(now.Add(-24*time.Hour), 2)
	if err != nil {
		t.Fatalf("job run health: %v", err)
	}
	if len(health.TopFailed) != 2 {
		t.Fatalf("expected the top 2 jobs, got %+v", health.TopFailed)
	}
	if health.TopFailed[0].Job != "alert_sweep" || health.TopFailed[0].Count != 3 {
		t.Fatalf("expected alert_sweep ×3 first, got %+v", health.TopFailed)
	}
	if health.Failed != 5 {
		t.Fatalf("expected 5 failures, got %+v", health)
	}

	// A non-positive limit still reports something rather than an empty list.
	health, err = db.JobRunHealth(now.Add(-24*time.Hour), 0)
	if err != nil {
		t.Fatalf("job run health: %v", err)
	}
	if len(health.TopFailed) != 3 {
		t.Fatalf("expected the default top 3 jobs, got %+v", health.TopFailed)
	}
}
