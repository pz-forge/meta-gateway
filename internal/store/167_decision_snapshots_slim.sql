-- Mark rows that already carry the compact candidate projection. Legacy rows
-- (full channel/member objects) default to 0 and are rewritten by
-- SlimLegacyDecisionSnapshots; new snapshots are inserted with slim = 1, so the
-- hourly GC pass only scans the backlog instead of decoding every snapshot.
ALTER TABLE decision_snapshots ADD COLUMN slim INTEGER NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_decision_snapshots_slim_pending
	ON decision_snapshots (id)
	WHERE slim = 0;
