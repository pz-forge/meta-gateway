-- Per-model output token ceiling learned from upstream rejections such as
-- "max_tokens must be at most 65536 for this model". The relay clamps future
-- requests to this value so the same rejection stops repeating.
ALTER TABLE model_capabilities ADD COLUMN max_output_tokens INTEGER NOT NULL DEFAULT 0;
