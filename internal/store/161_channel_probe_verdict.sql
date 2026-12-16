-- Separate non-error probe verdicts (for example probe_slow) from real probe
-- failures so last_probe_error only carries errors. Backfill legacy rows where
-- the slow verdict was stored in the error column.
ALTER TABLE channels ADD COLUMN last_probe_verdict TEXT NOT NULL DEFAULT '';

UPDATE channels
SET last_probe_verdict = 'probe_slow', last_probe_error = ''
WHERE last_probe_error = 'probe_slow';
