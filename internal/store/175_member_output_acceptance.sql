-- Long-output acceptance verdict per route member. Members added after this
-- migration get one long-output probe (a request that asks for a long answer)
-- pinned to them, so an upstream that silently caps output is caught before a
-- conversation hits it. Existing members are marked as legacy so the sweep
-- does not backfill probe traffic for the whole fleet.
CREATE TABLE IF NOT EXISTS member_output_acceptance (
    member_id INTEGER PRIMARY KEY,
    channel_id INTEGER NOT NULL DEFAULT 0,
    route_id INTEGER NOT NULL DEFAULT 0,
    model TEXT NOT NULL DEFAULT '',
    upstream_model TEXT NOT NULL DEFAULT '',
    ok INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    cap_tokens INTEGER NOT NULL DEFAULT 0,
    detail TEXT NOT NULL DEFAULT '',
    checked_at TEXT NOT NULL DEFAULT ''
);

INSERT OR IGNORE INTO member_output_acceptance
    (member_id, channel_id, route_id, model, ok, detail, checked_at)
SELECT rm.id, rm.channel_id, rm.route_id, '', 1, 'legacy member (pre-acceptance)',
       strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
FROM route_members rm;
