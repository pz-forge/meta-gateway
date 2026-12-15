-- probe_disabled opts a single channel out of every automatic probe: the health
-- sweep (GET /v1/models), the recovery probe for auto-disabled channels, and the
-- scheduled model probe. It exists because some upstreams treat any automated
-- traffic as abuse and ban the account for it, and because the alternative —
-- disabling the channel — would take it out of service entirely. Manual probes
-- started from the console still run: those are an explicit operator action.
ALTER TABLE channels ADD COLUMN probe_disabled INTEGER NOT NULL DEFAULT 0;
