package store

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// JobRun is one persisted execution record of a background job. Only compact
// summaries are stored; raw payloads belong in the job's own tables.
type JobRun struct {
	ID         int64
	Job        string
	StartedAt  string
	DurationMs int64
	Status     string
	Error      string
	Summary    string
}

const (
	jobRunErrorMaxBytes   = 500
	jobRunSummaryMaxBytes = 4000
)

// RecordJobRun persists a background job execution. Callers should treat the
// error as best-effort telemetry and never fail the job because of it.
func (s *DB) RecordJobRun(job string, started time.Time, duration time.Duration, runErr error, summary any) error {
	if s == nil || strings.TrimSpace(job) == "" {
		return nil
	}
	status := "ok"
	errText := ""
	if runErr != nil {
		status = "failed"
		errText = runErr.Error()
		if len(errText) > jobRunErrorMaxBytes {
			errText = errText[:jobRunErrorMaxBytes]
		}
	}
	summaryJSON := ""
	if summary != nil {
		if b, err := json.Marshal(summary); err == nil {
			if len(b) > jobRunSummaryMaxBytes {
				b = []byte(`{"truncated":true}`)
			}
			summaryJSON = string(b)
		}
	}
	if duration < 0 {
		duration = 0
	}
	_, err := s.Exec(
		`INSERT INTO job_runs(job, started_at, duration_ms, status, error, summary_json) VALUES(?,?,?,?,?,?)`,
		job, sqliteUTC(started), duration.Milliseconds(), status, errText, summaryJSON,
	)
	if err != nil {
		return fmt.Errorf("record job run: %w", err)
	}
	return nil
}

// RecentJobRuns returns the newest job run rows across all jobs.
func (s *DB) RecentJobRuns(limit int) ([]JobRun, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	rows, err := s.Query(`SELECT id, job, started_at, duration_ms, status, error, summary_json FROM job_runs ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("recent job runs: %w", err)
	}
	defer rows.Close()
	return scanJobRuns(rows)
}

// LatestJobRuns returns the most recent run for each job name.
func (s *DB) LatestJobRuns() ([]JobRun, error) {
	rows, err := s.Query(`SELECT id, job, started_at, duration_ms, status, error, summary_json FROM job_runs WHERE id IN (SELECT MAX(id) FROM job_runs GROUP BY job) ORDER BY job`)
	if err != nil {
		return nil, fmt.Errorf("latest job runs: %w", err)
	}
	defer rows.Close()
	return scanJobRuns(rows)
}

func scanJobRuns(rows interface {
	Next() bool
	Scan(...any) error
	Err() error
}) ([]JobRun, error) {
	var result []JobRun
	for rows.Next() {
		var run JobRun
		if err := rows.Scan(&run.ID, &run.Job, &run.StartedAt, &run.DurationMs, &run.Status, &run.Error, &run.Summary); err != nil {
			return nil, fmt.Errorf("job run scan: %w", err)
		}
		result = append(result, run)
	}
	return result, rows.Err()
}

// PruneJobRuns deletes job run rows started before the cutoff.
func (s *DB) PruneJobRuns(olderThan time.Time) (int64, error) {
	res, err := s.Exec(
		`DELETE FROM job_runs WHERE julianday(started_at) IS NOT NULL AND julianday(started_at) < julianday(?)`,
		sqliteUTC(olderThan),
	)
	if err != nil {
		return 0, fmt.Errorf("job runs prune: %w", err)
	}
	return res.RowsAffected()
}
