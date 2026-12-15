-- fallback_from records the model the client originally asked for when this
-- attempt only happened because route.fallback_models sent the request to a
-- different model. Empty on ordinary rows, so existing behaviour and every
-- pre-existing row read as "no fallback".
ALTER TABLE proxy_logs ADD COLUMN fallback_from TEXT NOT NULL DEFAULT '';
