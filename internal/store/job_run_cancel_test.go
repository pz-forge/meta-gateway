package store_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// A canceled run is not a failed run. The scheduler cancels job contexts on
// every process shutdown (and the admin "refresh now" handler passes the
// request context, so closing the page cancels too). Production showed the
// cost: every discovery_refresh failure in a seven-day window was just a
// shutdown cancellation, so the job's "failed" signal was pure noise.
func TestRecordJobRunMarksCancellationAsCanceled(t *testing.T) {
	db := openTestDB(t)
	if err := db.RecordJobRun("discovery_refresh", time.Now(), time.Second, context.Canceled, nil); err != nil {
		t.Fatal(err)
	}
	run, err := db.LatestJobRun("discovery_refresh")
	if err != nil || run == nil {
		t.Fatalf("latest = %v, %v", run, err)
	}
	if run.Status != "canceled" {
		t.Fatalf("status = %q, want canceled", run.Status)
	}
	if run.Error != context.Canceled.Error() {
		t.Fatalf("error = %q, want %q", run.Error, context.Canceled.Error())
	}
}

func TestRecordJobRunMarksWrappedCancellationAsCanceled(t *testing.T) {
	db := openTestDB(t)
	wrapped := fmt.Errorf("discovery: refresh all: %w", context.Canceled)
	if err := db.RecordJobRun("discovery_refresh", time.Now(), time.Second, wrapped, nil); err != nil {
		t.Fatal(err)
	}
	run, _ := db.LatestJobRun("discovery_refresh")
	if run == nil || run.Status != "canceled" {
		t.Fatalf("run = %+v, want canceled", run)
	}
}

// A deadline is a real failure: the job ran too long. Only deliberate
// cancellation is exempt.
func TestRecordJobRunKeepsDeadlineExceededAsFailed(t *testing.T) {
	db := openTestDB(t)
	if err := db.RecordJobRun("discovery_refresh", time.Now(), time.Second, context.DeadlineExceeded, nil); err != nil {
		t.Fatal(err)
	}
	run, _ := db.LatestJobRun("discovery_refresh")
	if run == nil || run.Status != "failed" {
		t.Fatalf("run = %+v, want failed", run)
	}
}

func TestRecordJobRunStillMarksOrdinaryErrorsAsFailed(t *testing.T) {
	db := openTestDB(t)
	if err := db.RecordJobRun("discovery_refresh", time.Now(), time.Second, errors.New("channel_list 500"), nil); err != nil {
		t.Fatal(err)
	}
	run, _ := db.LatestJobRun("discovery_refresh")
	if run == nil || run.Status != "failed" {
		t.Fatalf("run = %+v, want failed", run)
	}
}
