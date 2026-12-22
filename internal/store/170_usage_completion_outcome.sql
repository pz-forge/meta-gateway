-- usage_records only knew the HTTP status, so a delivery that answered 200 and
-- then broke mid-stream (stream_interrupted / stream_error_frame) was counted
-- as a success in the usage summary and never showed up in the failed series,
-- while the logs page already labels it failed. Carry the final delivery
-- outcome on the metered row so both views share one definition of "failed".
ALTER TABLE usage_records ADD COLUMN completion_outcome TEXT NOT NULL DEFAULT '';

-- Backfill existing rows from the final (non-merged) proxy log row that shares
-- the request id.
UPDATE usage_records
SET completion_outcome = COALESCE((
    SELECT pl.completion_outcome FROM proxy_logs pl
    WHERE pl.request_id = usage_records.request_id
      AND pl.merged_into IS NULL
      AND COALESCE(pl.completion_outcome, '') <> ''
    ORDER BY pl.id DESC
    LIMIT 1
), '');
