CREATE TABLE IF NOT EXISTS alert_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_id INTEGER NOT NULL DEFAULT 0,
    rule_name TEXT NOT NULL DEFAULT '',
    metric TEXT NOT NULL DEFAULT '',
    operator TEXT NOT NULL DEFAULT '',
    value REAL NOT NULL DEFAULT 0,
    threshold REAL NOT NULL DEFAULT 0,
    level TEXT NOT NULL DEFAULT 'warning',
    message TEXT NOT NULL DEFAULT '',
    fired_at TEXT NOT NULL,
    delivered INTEGER NOT NULL DEFAULT 0,
    delivery_error TEXT NOT NULL DEFAULT ''
);

CREATE INDEX IF NOT EXISTS idx_alert_events_fired_at ON alert_events(fired_at DESC);
