-- The escalating account_error cooldown (30m -> 1h -> ... -> 24h) used to keep
-- its streak in the proxy's memory only. Every process restart therefore put a
-- still-dead account back at the 30m base window: production showed 12 x 403
-- "banned" from one channel over 7h, each one landing in a fresh process, so
-- the penalty never escalated and the dead channel was re-hit every half hour.
-- Persist the streak next to the channel's other relay-health counters; it is
-- cleared by a successful relay (same UPDATE as consecutive_failures) and by
-- the admin "clear health" action.
ALTER TABLE channels ADD COLUMN account_error_streak INTEGER NOT NULL DEFAULT 0;
