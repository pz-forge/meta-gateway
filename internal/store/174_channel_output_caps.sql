-- Learned silent output ceilings, keyed per (channel, upstream model).
-- When an upstream ends a response with finish_reason=length shorter than the
-- client's output budget, the tokens it managed to emit are recorded here so
-- routing can avoid handing that member requests it cannot finish. Observations
-- older than the TTL are ignored, so a member whose upstream raised its limit
-- is retried instead of being excluded forever.
CREATE TABLE IF NOT EXISTS channel_output_caps (
    channel_id INTEGER NOT NULL,
    model TEXT NOT NULL,
    cap_tokens INTEGER NOT NULL,
    source TEXT NOT NULL DEFAULT 'relay',
    observations INTEGER NOT NULL DEFAULT 1,
    first_seen TEXT NOT NULL DEFAULT '',
    last_seen TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (channel_id, model)
);
