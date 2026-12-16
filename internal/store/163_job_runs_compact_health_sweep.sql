-- v4.24 recorded one job_runs row per channel probe (summary: channel_id/state).
-- v4.25 switched health_sweep to one aggregated row per round (summary: probed/
-- operational/...). Drop the legacy per-probe rows so the jobs history no longer
-- mixes two formats; the underlying probe history stays in channel_health_history.
DELETE FROM job_runs
WHERE job = 'health_sweep'
  AND summary_json LIKE '%"channel_id"%'
  AND summary_json NOT LIKE '%"probed"%';
