package healthsweep

import (
	"testing"
	"time"
)

// TestFlushJobBatchMajorityThreshold pins the v4.27.0 change that only marks a
// sweep round "failed" when a majority of probes errored. A single persistently
// broken channel must not paint every round red and hide real outages.
func TestFlushJobBatchMajorityThreshold(t *testing.T) {
	db := openSweepTestDB(t)
	svc := New(db, nil, nil, DefaultConfig())

	// 1 error out of 3 probes is not a majority: round is "ok", but the failure
	// is still recorded in the summary.
	svc.jobBatch = &sweepJobBatch{startedAt: time.Now(), states: map[string]int{}}
	svc.addJobProbeRun(1, ChannelHealth{State: StateOperational})
	svc.addJobProbeRun(2, ChannelHealth{State: StateOperational})
	svc.addJobProbeRun(3, ChannelHealth{State: StateError, Error: "probe_forbidden"})
	svc.flushJobBatch()

	run, err := db.LatestJobRun("health_sweep")
	if err != nil {
		t.Fatal(err)
	}
	if run == nil {
		t.Fatal("expected a health_sweep job run to be recorded")
	}
	if run.Status != "ok" {
		t.Fatalf("status = %q, want ok (1 of 3 failed is not a majority)", run.Status)
	}

	// A full failure is a majority: round is "failed".
	svc.jobBatch = &sweepJobBatch{startedAt: time.Now(), states: map[string]int{}}
	svc.addJobProbeRun(1, ChannelHealth{State: StateError, Error: "boom"})
	svc.addJobProbeRun(2, ChannelHealth{State: StateError, Error: "boom"})
	svc.addJobProbeRun(3, ChannelHealth{State: StateError, Error: "boom"})
	svc.flushJobBatch()

	run, err = db.LatestJobRun("health_sweep")
	if err != nil {
		t.Fatal(err)
	}
	if run == nil {
		t.Fatal("expected a second health_sweep job run")
	}
	if run.Status != "failed" {
		t.Fatalf("status = %q, want failed (3 of 3 failed is a majority)", run.Status)
	}
}
