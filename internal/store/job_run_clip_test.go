package store_test

import (
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestRecordJobRunClipsChineseErrorOnRuneBoundary(t *testing.T) {
	db := openTestDB(t)
	// 500 bytes is not a multiple of 3, so the old byte slice cut a Chinese
	// rune in half and the persisted error ended in U+FFFD.
	longErr := errors.New("探测失败：" + strings.Repeat("上游返回无可用渠道", 40))
	if err := db.RecordJobRun("health_sweep", time.Now(), time.Second, longErr, nil); err != nil {
		t.Fatal(err)
	}
	run, err := db.LatestJobRun("health_sweep")
	if err != nil || run == nil {
		t.Fatalf("latest = %v, %v", run, err)
	}
	if run.Status != "failed" {
		t.Fatalf("status = %q", run.Status)
	}
	if len(run.Error) > 500 {
		t.Fatalf("error len = %d > 500", len(run.Error))
	}
	if !utf8.ValidString(run.Error) {
		t.Fatalf("stored error is not valid UTF-8: %q", run.Error)
	}
	if strings.ContainsRune(run.Error, utf8.RuneError) {
		t.Fatalf("stored error contains U+FFFD: %q", run.Error)
	}
	if !strings.HasPrefix(longErr.Error(), run.Error) {
		t.Fatalf("clipped error is not a prefix")
	}
}

func TestRecordJobRunKeepsShortError(t *testing.T) {
	db := openTestDB(t)
	if err := db.RecordJobRun("gc", time.Now(), time.Millisecond, errors.New("boom"), nil); err != nil {
		t.Fatal(err)
	}
	run, _ := db.LatestJobRun("gc")
	if run == nil || run.Error != "boom" {
		t.Fatalf("run = %+v", run)
	}
}
