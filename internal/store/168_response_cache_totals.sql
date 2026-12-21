-- Lifetime counters for the exact-match response cache: hits, misses,
-- coalesced followers and the tokens those replays saved. The cached responses
-- themselves stay in memory on purpose (a restart is also a cache flush), but
-- the statistics used to reset to zero on every deploy, which made the console
-- card useless right after an update. This single-row table keeps the
-- cumulative numbers alive across restarts.
CREATE TABLE IF NOT EXISTS response_cache_totals (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	hits INTEGER NOT NULL DEFAULT 0,
	coalesced INTEGER NOT NULL DEFAULT 0,
	misses INTEGER NOT NULL DEFAULT 0,
	saved_prompt_tokens INTEGER NOT NULL DEFAULT 0,
	saved_completion_tokens INTEGER NOT NULL DEFAULT 0,
	skipped_path INTEGER NOT NULL DEFAULT 0,
	skipped_sampling INTEGER NOT NULL DEFAULT 0,
	skipped_no_store INTEGER NOT NULL DEFAULT 0,
	skipped_invalid INTEGER NOT NULL DEFAULT 0,
	-- since is the RFC3339 moment this cumulative window began; empty when the
	-- row has never been written by a running process.
	since TEXT NOT NULL DEFAULT '',
	updated_at TEXT NOT NULL DEFAULT (datetime('now'))
);
