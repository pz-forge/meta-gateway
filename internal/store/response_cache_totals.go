package store

import (
	"database/sql"
	"errors"
	"time"
)

// ResponseCacheTotals is the single-row cumulative counter document behind the
// exact-match response cache card. The cache entries themselves are
// intentionally in-memory (a restart doubles as a flush); only these counters
// are durable so hit rate and saved tokens keep accumulating across deploys.
type ResponseCacheTotals struct {
	Hits                  int64
	Coalesced             int64
	Misses                int64
	SavedPromptTokens     int64
	SavedCompletionTokens int64
	SkippedPath           int64
	SkippedSampling       int64
	SkippedNoStore        int64
	SkippedInvalid        int64
	// Unstored* split the cache-eligible misses that were never stored:
	// upstream error, non-2xx response, body over the capture cap, or a
	// delivery the client canceled.
	UnstoredError    int64
	UnstoredStatus   int64
	UnstoredOverflow int64
	UnstoredCanceled int64
	// Since is when the cumulative window started (zero when never written).
	Since time.Time
}

// LoadResponseCacheTotals returns the persisted counters. The bool reports
// whether a row exists; a missing row is not an error (first run).
func (db *DB) LoadResponseCacheTotals() (ResponseCacheTotals, bool, error) {
	var (
		totals ResponseCacheTotals
		since  string
	)
	err := db.QueryRow(`
		SELECT hits, coalesced, misses, saved_prompt_tokens, saved_completion_tokens,
		       skipped_path, skipped_sampling, skipped_no_store, skipped_invalid,
		       unstored_error, unstored_status, unstored_overflow, unstored_canceled, since
		FROM response_cache_totals
		WHERE id = 1`).Scan(
		&totals.Hits, &totals.Coalesced, &totals.Misses,
		&totals.SavedPromptTokens, &totals.SavedCompletionTokens,
		&totals.SkippedPath, &totals.SkippedSampling,
		&totals.SkippedNoStore, &totals.SkippedInvalid,
		&totals.UnstoredError, &totals.UnstoredStatus,
		&totals.UnstoredOverflow, &totals.UnstoredCanceled, &since,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return ResponseCacheTotals{}, false, nil
	}
	if err != nil {
		return ResponseCacheTotals{}, false, err
	}
	if since != "" {
		if ts, perr := time.Parse(time.RFC3339, since); perr == nil {
			totals.Since = ts.UTC()
		}
	}
	return totals, true, nil
}

// SaveResponseCacheTotals overwrites the counter row (id is fixed to 1 so the
// table can never grow past one row).
func (db *DB) SaveResponseCacheTotals(totals ResponseCacheTotals) error {
	since := ""
	if !totals.Since.IsZero() {
		since = totals.Since.UTC().Format(time.RFC3339)
	}
	_, err := db.Exec(`
		INSERT INTO response_cache_totals
			(id, hits, coalesced, misses, saved_prompt_tokens, saved_completion_tokens,
			 skipped_path, skipped_sampling, skipped_no_store, skipped_invalid,
			 unstored_error, unstored_status, unstored_overflow, unstored_canceled, since, updated_at)
		VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, datetime('now'))
		ON CONFLICT(id) DO UPDATE SET
			hits = excluded.hits,
			coalesced = excluded.coalesced,
			misses = excluded.misses,
			saved_prompt_tokens = excluded.saved_prompt_tokens,
			saved_completion_tokens = excluded.saved_completion_tokens,
			skipped_path = excluded.skipped_path,
			skipped_sampling = excluded.skipped_sampling,
			skipped_no_store = excluded.skipped_no_store,
			skipped_invalid = excluded.skipped_invalid,
			unstored_error = excluded.unstored_error,
			unstored_status = excluded.unstored_status,
			unstored_overflow = excluded.unstored_overflow,
			unstored_canceled = excluded.unstored_canceled,
			since = excluded.since,
			updated_at = datetime('now')`,
		totals.Hits, totals.Coalesced, totals.Misses,
		totals.SavedPromptTokens, totals.SavedCompletionTokens,
		totals.SkippedPath, totals.SkippedSampling,
		totals.SkippedNoStore, totals.SkippedInvalid,
		totals.UnstoredError, totals.UnstoredStatus,
		totals.UnstoredOverflow, totals.UnstoredCanceled, since,
	)
	return err
}
