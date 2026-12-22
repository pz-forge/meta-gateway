package store

import (
	"testing"
	"time"
)

func TestResponseCacheTotalsRoundTrip(t *testing.T) {
	db, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if _, ok, err := db.LoadResponseCacheTotals(); err != nil || ok {
		t.Fatalf("fresh database: ok=%v err=%v, want a missing row", ok, err)
	}

	since := time.Date(2026, 12, 21, 20, 0, 0, 0, time.UTC)
	want := ResponseCacheTotals{
		Hits:                  7,
		Coalesced:             2,
		Misses:                19,
		SavedPromptTokens:     1200,
		SavedCompletionTokens: 300,
		SkippedPath:           1,
		SkippedSampling:       3,
		SkippedNoStore:        4,
		SkippedInvalid:        5,
		UnstoredError:         6,
		UnstoredStatus:        7,
		UnstoredOverflow:      8,
		UnstoredCanceled:      9,
		Since:                 since,
	}
	if err := db.SaveResponseCacheTotals(want); err != nil {
		t.Fatal(err)
	}
	got, ok, err := db.LoadResponseCacheTotals()
	if err != nil || !ok {
		t.Fatalf("load: ok=%v err=%v", ok, err)
	}
	if got.Hits != want.Hits || got.Coalesced != want.Coalesced || got.Misses != want.Misses ||
		got.SavedPromptTokens != want.SavedPromptTokens || got.SavedCompletionTokens != want.SavedCompletionTokens ||
		got.SkippedPath != want.SkippedPath || got.SkippedSampling != want.SkippedSampling ||
		got.SkippedNoStore != want.SkippedNoStore || got.SkippedInvalid != want.SkippedInvalid ||
		got.UnstoredError != want.UnstoredError || got.UnstoredStatus != want.UnstoredStatus ||
		got.UnstoredOverflow != want.UnstoredOverflow || got.UnstoredCanceled != want.UnstoredCanceled {
		t.Fatalf("round trip mismatch: got %+v want %+v", got, want)
	}
	if !got.Since.Equal(since) {
		t.Fatalf("since = %v, want %v", got.Since, since)
	}

	// The table is a single row: a second save overwrites instead of appending.
	want.Hits = 9
	if err := db.SaveResponseCacheTotals(want); err != nil {
		t.Fatal(err)
	}
	var rows int
	if err := db.QueryRow(`SELECT COUNT(*) FROM response_cache_totals`).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("rows = %d, want 1", rows)
	}
	got, _, err = db.LoadResponseCacheTotals()
	if err != nil || got.Hits != 9 {
		t.Fatalf("overwrite: hits=%d err=%v", got.Hits, err)
	}
}
