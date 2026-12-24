-- Persist the consecutive suspicious-shrink counter so the discovery shrink
-- guard survives process restarts (deploys) instead of starting from zero.
CREATE TABLE IF NOT EXISTS discovery_shrink_streaks (
    channel_id INTEGER PRIMARY KEY,
    streak INTEGER NOT NULL DEFAULT 0,
    updated_at TEXT NOT NULL DEFAULT ''
);
