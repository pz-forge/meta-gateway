-- Transient upstream failures used to be written as permanent "failed"
-- verdicts, and Pending only ever picked members with no verdict at all -- so
-- one 429, one 500 or one network blip removed a perfectly healthy member from
-- acceptance forever (prod: members 927/928 on channel 32 were poisoned by a
-- single "500 Model service temporarily unavailable"). Track the attempt count
-- and a retry deadline instead: a transient failure schedules a bounded
-- exponential backoff and the member re-enters Pending once the deadline
-- passes; only after the attempt budget is spent does it settle as permanent.
ALTER TABLE member_output_acceptance ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
ALTER TABLE member_output_acceptance ADD COLUMN next_retry_at TEXT NOT NULL DEFAULT '';

-- Recover verdicts the old code poisoned with a transient-looking failure:
-- schedule an immediate re-check so the sweep runs them again after deploy
-- instead of waiting for an operator to delete the row by hand.
UPDATE member_output_acceptance
SET attempts = 0,
    next_retry_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
WHERE ok = 0
  AND (detail LIKE 'upstream status 408%'
       OR detail LIKE 'upstream status 409%'
       OR detail LIKE 'upstream status 425%'
       OR detail LIKE 'upstream status 429%'
       OR detail LIKE 'upstream status 5%'
       OR detail LIKE 'upstream error:%'
       OR detail LIKE 'empty result from proxy%');
