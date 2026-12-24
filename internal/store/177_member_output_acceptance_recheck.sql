-- 176 introduced a bounded retry budget, and spending it parked the member with
-- an empty next_retry_at -- which Pending never picks again. That is a burial
-- for good, and the budget only lasts ~2h20m (2m+6m+18m+54m+1h), so a relay
-- that answers 500 "Model service temporarily unavailable" for a whole
-- afternoon ends up excluded permanently (prod: members 927/928 on channel 32
-- burned all five attempts right after the v4.182.0 deploy).
--
-- Exhausted members now keep their failed verdict but get a 12h recheck
-- deadline. Re-arm the ones the previous build already parked so they are
-- swept again after this deploy instead of waiting for an operator to delete
-- the row by hand.
UPDATE member_output_acceptance
SET attempts = 0,
    next_retry_at = strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
WHERE ok = 0
  AND trim(next_retry_at) = ''
  AND detail LIKE '%gave up after %';
