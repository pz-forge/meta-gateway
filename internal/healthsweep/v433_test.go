package healthsweep

import (
	"errors"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

// TestDegradedTransitionDebounced pins the probe_slow hysteresis: a single
// slow sample is a latency blip and must not flip the channel state (and send
// a degraded + recovered notification pair); two consecutive samples of the
// new state are required. Error remains immediate.
func TestDegradedTransitionDebounced(t *testing.T) {
	fake := &fakeProber{lat: map[int64]int{1: 100}, errs: map[int64]error{}}
	db := openSweepTestDB(t)
	if _, err := db.Channel.Create(&domain.Channel{Name: "flappy", Status: domain.StatusEnabled}); err != nil {
		t.Fatal(err)
	}
	svc := New(db, fake, nil, DefaultConfig())

	svc.probeOnce(1) // first sample ever: adopted immediately
	if got := svc.currentHealth(1).State; got != StateOperational {
		t.Fatalf("first sample state=%q want operational", got)
	}

	fake.lat[1] = 5000
	svc.probeOnce(1)
	if got := svc.currentHealth(1).State; got != StateOperational {
		t.Fatalf("one slow sample flipped the state to %q (must be debounced)", got)
	}
	svc.probeOnce(1)
	if got := svc.currentHealth(1).State; got != StateDegraded {
		t.Fatalf("two consecutive slow samples: state=%q want degraded", got)
	}

	fake.lat[1] = 100
	svc.probeOnce(1)
	if got := svc.currentHealth(1).State; got != StateDegraded {
		t.Fatalf("one fast sample flipped the state back to %q (must be debounced)", got)
	}
	// A slow sample in between cancels the pending recovery: the next fast
	// sample must start the debounce over again.
	fake.lat[1] = 5000
	svc.probeOnce(1)
	fake.lat[1] = 100
	svc.probeOnce(1)
	if got := svc.currentHealth(1).State; got != StateDegraded {
		t.Fatalf("pending recovery was not reset by a slow sample: state=%q", got)
	}
	svc.probeOnce(1)
	if got := svc.currentHealth(1).State; got != StateOperational {
		t.Fatalf("two consecutive fast samples: state=%q want operational", got)
	}
}

// TestProbeErrorIsAdoptedImmediately makes sure the debounce only applies to
// latency blips: a probe error is a real failure and must flip the state on
// the first sample (and recovery from an error is immediate as well).
func TestProbeErrorIsAdoptedImmediately(t *testing.T) {
	fake := &fakeProber{lat: map[int64]int{1: 100}, errs: map[int64]error{}}
	db := openSweepTestDB(t)
	if _, err := db.Channel.Create(&domain.Channel{Name: "broken", Status: domain.StatusEnabled}); err != nil {
		t.Fatal(err)
	}
	svc := New(db, fake, nil, DefaultConfig())
	svc.probeOnce(1)

	fake.errs[1] = errors.New("boom")
	svc.probeOnce(1)
	if got := svc.currentHealth(1).State; got != StateError {
		t.Fatalf("one error sample: state=%q want error (not debounced)", got)
	}

	delete(fake.errs, 1)
	svc.probeOnce(1)
	if got := svc.currentHealth(1).State; got != StateOperational {
		t.Fatalf("recovery from error: state=%q want operational", got)
	}
}

// TestFlushJobBatchSmallSampleNotFailed pins the v4.33.0 minimum-sample guard:
// a 5-minute flush window often holds a single probe, so "1 of 1 failed" must
// not mark the whole sweep round failed for one flaky channel.
func TestFlushJobBatchSmallSampleNotFailed(t *testing.T) {
	db := openSweepTestDB(t)
	svc := New(db, nil, nil, DefaultConfig())

	svc.jobBatch = &sweepJobBatch{startedAt: time.Now(), states: map[string]int{}}
	svc.addJobProbeRun(1, ChannelHealth{State: StateError, Error: "upstream_failure"})
	svc.flushJobBatch()
	run, err := db.LatestJobRun("health_sweep")
	if err != nil {
		t.Fatal(err)
	}
	if run == nil {
		t.Fatal("expected a health_sweep job run")
	}
	if run.Status != "ok" {
		t.Fatalf("status = %q, want ok (1 of 1 sample is not enough to call it a majority)", run.Status)
	}

	// Two errors out of three samples is a majority and still flags the round.
	svc.jobBatch = &sweepJobBatch{startedAt: time.Now(), states: map[string]int{}}
	svc.addJobProbeRun(1, ChannelHealth{State: StateError, Error: "boom"})
	svc.addJobProbeRun(2, ChannelHealth{State: StateError, Error: "boom"})
	svc.addJobProbeRun(3, ChannelHealth{State: StateOperational})
	svc.flushJobBatch()
	run, err = db.LatestJobRun("health_sweep")
	if err != nil {
		t.Fatal(err)
	}
	if run == nil || run.Status != "failed" {
		t.Fatalf("2 of 3 errors: run=%+v, want failed", run)
	}
}
