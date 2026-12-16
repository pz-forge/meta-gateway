-- Persistent history for background job runs (GC, discovery, health sweep,
-- site probe, balance sweep, model catalog sync, backups). Container restarts
-- used to erase the logs and the in-memory last-run state.
CREATE TABLE IF NOT EXISTS job_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job TEXT NOT NULL,
    started_at TEXT NOT NULL,
    duration_ms INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    error TEXT NOT NULL DEFAULT '',
    summary_json TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_job_runs_job_id ON job_runs(job, id DESC);
CREATE INDEX IF NOT EXISTS idx_job_runs_started_at ON job_runs(started_at);
