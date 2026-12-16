-- Model-change alerts default to once per day instead of repeating on every
-- health sweep. Operators who explicitly set a repeat interval keep it.
UPDATE alert_rules
SET repeat_after_seconds = 86400
WHERE metric IN ('model_change_removed', 'model_change_affected_routes')
  AND repeat_after_seconds = 0;
