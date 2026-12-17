-- Auto-collect: an optional regular expression matched against each channel's
-- upstream model name. When set, every discovered model matching it is attached
-- to the aggregate route as a {"real": model} member, so a new site/model name
-- joins the aggregate without the operator re-running the create-time fan-out.
-- Empty string disables auto-collect (the default for existing aggregates).
ALTER TABLE model_aggregates ADD COLUMN auto_pattern TEXT NOT NULL DEFAULT '';
