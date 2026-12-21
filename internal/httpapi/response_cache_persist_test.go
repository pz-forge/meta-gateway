package httpapi

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/store"
)

type fakeTotalsSink struct {
	totals store.ResponseCacheTotals
	found  bool
	saves  int
}

func (f *fakeTotalsSink) LoadResponseCacheTotals() (store.ResponseCacheTotals, bool, error) {
	return f.totals, f.found, nil
}

func (f *fakeTotalsSink) SaveResponseCacheTotals(totals store.ResponseCacheTotals) error {
	f.totals = totals
	f.found = true
	f.saves++
	return nil
}

// A restart must not zero the lifetime counters: a new process has to pick up
// where the previous one left off and keep writing into the same window.
func TestResponseCacheTotalsSurviveRestart(t *testing.T) {
	sink := &fakeTotalsSink{}

	first := newResponseCache(time.Minute, 4, 1024)
	first.attachPersistence(sink)
	first.recordHit(11, 3)
	first.recordMiss()
	first.recordSkip("sampling")
	first.flushTotals()
	if sink.saves == 0 || !sink.found {
		t.Fatalf("flush should have persisted the counters: found=%v saves=%d", sink.found, sink.saves)
	}

	second := newResponseCache(time.Minute, 4, 1024)
	second.attachPersistence(sink)
	stats := second.snapshot()
	if stats.Hits != 1 || stats.Misses != 1 || stats.SkippedSampling != 1 {
		t.Fatalf("counters did not carry over: hits=%d misses=%d skipped_sampling=%d",
			stats.Hits, stats.Misses, stats.SkippedSampling)
	}
	if stats.SavedTotalTokens != 14 {
		t.Fatalf("saved_total_tokens = %d, want 14", stats.SavedTotalTokens)
	}
	if stats.Since == "" {
		t.Fatal("since should report the cumulative window start")
	}

	// Counters keep accumulating in the same row after the restart.
	second.recordHit(1, 1)
	second.flushTotals()
	if sink.totals.Hits != 2 || sink.totals.SavedPromptTokens != 12 || sink.totals.SavedCompletionTokens != 4 {
		t.Fatalf("post-restart totals = hits %d / saved %d+%d, want 2 / 12+4",
			sink.totals.Hits, sink.totals.SavedPromptTokens, sink.totals.SavedCompletionTokens)
	}
	if sink.totals.Since.IsZero() {
		t.Fatal("since must survive the second flush")
	}
}

// A cache without a sink keeps the old in-memory-only behaviour and never
// blocks on persistence.
func TestResponseCacheWithoutSinkStaysInMemory(t *testing.T) {
	c := newResponseCache(time.Minute, 4, 1024)
	c.recordHit(2, 1)
	c.flushTotals() // no sink attached: must be a no-op
	if stats := c.snapshot(); stats.Hits != 1 || stats.Since != "" {
		t.Fatalf("unexpected stats: hits=%d since=%q", stats.Hits, stats.Since)
	}
}
