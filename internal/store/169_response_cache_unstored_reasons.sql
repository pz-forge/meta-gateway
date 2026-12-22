-- Split the cache's "cache-eligible miss that was never stored" cases so the
-- stats card can explain why entries stay low without guessing: upstream
-- error, non-2xx response, body larger than the capture cap, or a delivery the
-- client canceled mid-stream.
ALTER TABLE response_cache_totals ADD COLUMN unstored_error INTEGER NOT NULL DEFAULT 0;
ALTER TABLE response_cache_totals ADD COLUMN unstored_status INTEGER NOT NULL DEFAULT 0;
ALTER TABLE response_cache_totals ADD COLUMN unstored_overflow INTEGER NOT NULL DEFAULT 0;
ALTER TABLE response_cache_totals ADD COLUMN unstored_canceled INTEGER NOT NULL DEFAULT 0;
