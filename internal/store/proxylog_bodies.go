package store

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// ProxyLogBody is an optional captured request/response body for one relay
// attempt. Bodies are truncated before insert; Truncated flags say whether the
// stored text is a prefix.
type ProxyLogBody struct {
	ID                int64     `json:"id"`
	LogID             int64     `json:"log_id"`
	RequestID         string    `json:"request_id"`
	Path              string    `json:"path"`
	Model             string    `json:"model"`
	Stream            bool      `json:"stream"`
	RequestBody       string    `json:"request_body"`
	ResponseBody      string    `json:"response_body"`
	RequestTruncated  bool      `json:"request_truncated"`
	ResponseTruncated bool      `json:"response_truncated"`
	CreatedAt         time.Time `json:"created_at"`
}

// InsertBody stores a captured body pair. Empty RequestID is allowed (some
// rejected requests never reached routing).
func (s *ProxyLogStore) InsertBody(b *ProxyLogBody) (int64, error) {
	if b == nil {
		return 0, nil
	}
	stream := 0
	if b.Stream {
		stream = 1
	}
	res, err := s.db.Exec(
		`INSERT INTO proxy_log_bodies (log_id, request_id, path, model, stream, request_body, response_body, request_truncated, response_truncated, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		b.LogID, b.RequestID, b.Path, b.Model, stream, b.RequestBody, b.ResponseBody,
		boolInt(b.RequestTruncated), boolInt(b.ResponseTruncated), sqliteUTC(time.Now()),
	)
	if err != nil {
		return 0, fmt.Errorf("proxylog body insert: %w", err)
	}
	return res.LastInsertId()
}

// GetBodyByLogID returns the captured body for a log row, or (nil, nil) when
// capture was off for that request.
func (s *ProxyLogStore) GetBodyByLogID(logID int64) (*ProxyLogBody, error) {
	if logID <= 0 {
		return nil, nil
	}
	return s.getBodyWhere("log_id = ?", logID)
}

// GetBodyByRequestID returns the newest captured body for a request id.
func (s *ProxyLogStore) GetBodyByRequestID(requestID string) (*ProxyLogBody, error) {
	if requestID == "" {
		return nil, nil
	}
	return s.getBodyWhere("request_id = ?", requestID)
}

func (s *ProxyLogStore) getBodyWhere(cond string, arg any) (*ProxyLogBody, error) {
	row := s.db.QueryRow(
		`SELECT id, log_id, request_id, path, model, stream, request_body, response_body, request_truncated, response_truncated, created_at
		 FROM proxy_log_bodies WHERE `+cond+` ORDER BY id DESC LIMIT 1`, arg)
	var b ProxyLogBody
	var stream, reqTrunc, respTrunc int
	var createdAt string
	err := row.Scan(&b.ID, &b.LogID, &b.RequestID, &b.Path, &b.Model, &stream, &b.RequestBody, &b.ResponseBody, &reqTrunc, &respTrunc, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("proxylog body get: %w", err)
	}
	b.Stream = stream != 0
	b.RequestTruncated = reqTrunc != 0
	b.ResponseTruncated = respTrunc != 0
	if t, err := parseSQLiteTime(createdAt); err == nil {
		b.CreatedAt = t
	}
	return &b, nil
}

// DeleteBodiesBefore prunes captured bodies older than cutoff (retention GC).
func (s *ProxyLogStore) DeleteBodiesBefore(cutoff time.Time) (int64, error) {
	res, err := s.db.Exec(`DELETE FROM proxy_log_bodies WHERE created_at < ?`, sqliteUTC(cutoff))
	if err != nil {
		return 0, fmt.Errorf("proxylog body prune: %w", err)
	}
	return res.RowsAffected()
}
