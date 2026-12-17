-- Tombstones for aggregate auto-collect: when an operator removes a member
-- from an aggregate route, the (route, channel, upstream model) triple is
-- recorded here so the next discovery reconcile / pattern re-apply does not
-- silently add it right back. Saving the pattern again resets the tombstones.
CREATE TABLE IF NOT EXISTS aggregate_auto_skips (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    route_id INTEGER NOT NULL REFERENCES routes(id) ON DELETE CASCADE,
    channel_id INTEGER NOT NULL REFERENCES channels(id) ON DELETE CASCADE,
    model TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    UNIQUE(route_id, channel_id, model)
);

CREATE INDEX IF NOT EXISTS idx_aggregate_auto_skips_route
    ON aggregate_auto_skips(route_id);
