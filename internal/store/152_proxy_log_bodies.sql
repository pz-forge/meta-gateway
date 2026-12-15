-- Optional request/response body capture for relay calls. Kept in a separate
-- table so the hot proxy_logs table stays small and bodies can be pruned or
-- dropped independently. The mode (off / failures_only / all) and truncation
-- limit are configured with RELAY_BODY_CAPTURE_*.
CREATE TABLE IF NOT EXISTS proxy_log_bodies (
	id INTEGER PRIMARY KEY AUTOINCREMENT,
	log_id INTEGER NOT NULL DEFAULT 0,
	request_id TEXT NOT NULL DEFAULT '',
	path TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL DEFAULT '',
	stream INTEGER NOT NULL DEFAULT 0,
	request_body TEXT NOT NULL DEFAULT '',
	response_body TEXT NOT NULL DEFAULT '',
	request_truncated INTEGER NOT NULL DEFAULT 0,
	response_truncated INTEGER NOT NULL DEFAULT 0,
	created_at TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_proxy_log_bodies_log_id ON proxy_log_bodies(log_id);
CREATE INDEX IF NOT EXISTS idx_proxy_log_bodies_request_id ON proxy_log_bodies(request_id);
CREATE INDEX IF NOT EXISTS idx_proxy_log_bodies_created_at ON proxy_log_bodies(created_at);
