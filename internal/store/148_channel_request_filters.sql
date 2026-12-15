-- Request-content channel filters: a channel that cannot serve a request is
-- skipped before an attempt is spent on it (the selector never sees it), rather
-- than failing the request mid-flight.
--   exclude_request_types  JSON array of labels the request must not carry:
--                          image, audio, video, file, tools, tool_choice,
--                          stream, response_format.
--   exclude_request_rules  JSON array of {name, match} rules; when match hits
--                          the body/model/protocol/headers the channel is skipped.
--   max_request_body_bytes  skip the channel when the request body is larger
--                          than this (0 = no limit).
-- post_body_overrides is a JSON object of JSON-path → value injected into every
-- request body sent on this channel (uni-api's post_body_parameter_overrides),
-- e.g. {"stream_options.include_usage": true}. It is the unconditional form;
-- conditional rewrites stay in payload_rules.
ALTER TABLE channels ADD COLUMN exclude_request_types TEXT NOT NULL DEFAULT '';
ALTER TABLE channels ADD COLUMN exclude_request_rules TEXT NOT NULL DEFAULT '';
ALTER TABLE channels ADD COLUMN max_request_body_bytes INTEGER NOT NULL DEFAULT 0;
ALTER TABLE channels ADD COLUMN post_body_overrides TEXT NOT NULL DEFAULT '';
