-- Runtime switches for the exhausted candidate walk (v4.41.0).
-- NULL leaves older rows on the safe defaults: the switch off and no extra
-- wall-clock cap (0 = walk until the candidate pool is empty).
ALTER TABLE runtime_settings ADD COLUMN exhaust_channel_failover_enabled INTEGER;
ALTER TABLE runtime_settings ADD COLUMN failover_budget_seconds INTEGER;
