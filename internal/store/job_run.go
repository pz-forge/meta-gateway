package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/lan/meta-gateway/internal/textclip"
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
		// A canceled run is not a failed run: on every process shutdown (and
		// whenever an admin closes the "refresh now" page) the scheduler cancels
		// the job context, and marking that "failed" makes the job history lie.
		// In production every single discovery_refresh failure over a week was
		// just a shutdown cancellation, so the signal was pure noise. A
		// DeadlineExceeded still means the job ran too long and stays "failed".
		if errors.Is(runErr, context.Canceled) {
			status = "canceled"
		} else {
			status = "failed"
		}
		errText = runErr.Error()
		// Clip on a UTF-8 boundary: Chinese job errors would otherwise end in
		// a broken rune and show up as U+FFFD in /admin/jobs.
		if cut, clipped := textclip.Bytes(errText, jobRunErrorMaxBytes); clipped {
			errText = cut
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

// JobRunFilter narrows job run queries. Empty fields mean "no filter".
type JobRunFilter struct {
	Job    string
	Status string
	Limit  int
}

// RecentJobRuns returns the newest job run rows across all jobs.
func (s *DB) RecentJobRuns(limit int) ([]JobRun, error) {
	return s.RecentJobRunsFiltered(JobRunFilter{Limit: limit})
}

// RecentJobRunsFiltered returns the newest job run rows matching the optional
// job/status filters. limit defaults to 50 and is capped at 500.
func (s *DB) RecentJobRunsFiltered(filter JobRunFilter) ([]JobRun, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 500 {
		limit = 500
	}
	where := make([]string, 0, 2)
	args := make([]any, 0, 3)
	if job := strings.TrimSpace(filter.Job); job != "" {
		where = append(where, "job = ?")
		args = append(args, job)
	}
	if status := strings.TrimSpace(filter.Status); status != "" {
		where = append(where, "status = ?")
		args = append(args, status)
	}
	query := `SELECT id, job, started_at, duration_ms, status, error, summary_json FROM job_runs`
	if len(where) > 0 {
		query += " WHERE " + strings.Join(where, " AND ")
	}
	query += " ORDER BY id DESC LIMIT ?"
	args = append(args, limit)
	rows, err := s.Query(query, args...)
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

// LatestJobRun returns the newest run for a single job, or nil when the job has
// never recorded a run.
func (s *DB) LatestJobRun(job string) (*JobRun, error) {
	rows, err := s.Query(`SELECT id, job, started_at, duration_ms, status, error, summary_json FROM job_runs WHERE job = ? ORDER BY id DESC LIMIT 1`, job)
	if err != nil {
		return nil, fmt.Errorf("latest job run: %w", err)
	}
	defer rows.Close()
	runs, err := scanJobRuns(rows)
	if err != nil {
		return nil, err
	}
	if len(runs) == 0 {
		return nil, nil
	}
	return &runs[0], nil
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

// FailedJob is one job name that failed inside a window.
type FailedJob struct {
	Job    string
	Count  int
	LastAt string
}

// JobHealth summarizes the background job executions started since a time.
type JobHealth struct {
	Total     int
	OK        int
	Failed    int
	Canceled  int
	TopFailed []FailedJob
}

// JobRunHealth aggregates the job_runs rows started since the given time, plus
// the jobs that failed most often in that window.
//
// Why the daily digest needs this: it already reports channels, requests,
// failures and cost, but the scheduled jobs themselves — backup, db_gc,
// discovery_refresh, the alert sweep — report nowhere. Their only trace is a row
// in the console's job history, a tab the operator rarely opens, and no alert
// rule fires on a failed job, so a backup that has been failing every night stays
// invisible until the night the backup is actually needed. Canceled runs are
// counted separately on purpose: a cancellation is a deploy/shutdown artifact,
// not a job defect (that is exactly why RecordJobRun records it as "canceled").
// skip drops job names whose "failed" status is not a task defect — health_sweep
// marks a run failed whenever most probed channels are down ("2 of 3 probes
// failed") even though the sweep itself ran fine, and the digest already reports
// those channels in its own health line, so counting them here would announce a
// job failure while the same message says a channel is down.
func (s *DB) JobRunHealth(since time.Time, topFailed int, skip ...string) (JobHealth, error) {
	var h JobHealth
	where := "julianday(started_at) >= julianday(?)"
	whereArgs := []any{sqliteUTC(since)}
	names := make([]string, 0, len(skip))
	for _, name := range skip {
		if name = strings.TrimSpace(name); name != "" {
			names = append(names, name)
		}
	}
	if len(names) > 0 {
		where += " AND job NOT IN (" + strings.TrimSuffix(strings.Repeat("?,", len(names)), ",") + ")"
		for _, name := range names {
			whereArgs = append(whereArgs, name)
		}
	}
	rows, err := s.Query(
		`SELECT status, COUNT(*) FROM job_runs WHERE `+where+` GROUP BY status`,
		whereArgs...,
	)
	if err != nil {
		return h, fmt.Errorf("job run health: %w", err)
	}
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			rows.Close()
			return h, fmt.Errorf("job run health scan: %w", err)
		}
		h.Total += n
		switch status {
		case "ok":
			h.OK += n
		case "failed":
			h.Failed += n
		case "canceled":
			h.Canceled += n
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return h, err
	}
	if h.Failed == 0 {
		return h, nil
	}
	if topFailed <= 0 {
		topFailed = 3
	}
	if topFailed > 10 {
		topFailed = 10
	}
	rows, err = s.Query(
		`SELECT job, COUNT(*), COALESCE(MAX(started_at), '')
		 FROM job_runs WHERE status = 'failed' AND `+where+`
		 GROUP BY job ORDER BY COUNT(*) DESC, job LIMIT ?`,
		append(whereArgs[:len(whereArgs):len(whereArgs)], topFailed)...,
	)
	if err != nil {
		return h, fmt.Errorf("job run health failures: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var f FailedJob
		if err := rows.Scan(&f.Job, &f.Count, &f.LastAt); err != nil {
			return h, fmt.Errorf("job run health failure scan: %w", err)
		}
		h.TopFailed = append(h.TopFailed, f)
	}
	return h, rows.Err()
}

// SilentJob is a job that used to run but has stopped being scheduled.
type SilentJob struct {
	Job       string
	LastRunAt time.Time
}

// jobRunLayout matches the started_at format written by sqliteUTC.
const jobRunLayout = "2006-01-02 15:04:05"

// SilentJobs returns jobs that have run inside the lookback window but have not
// started for longer than staleAfter, oldest first.
//
// This covers the one failure mode job_runs otherwise cannot report at all: a
// job that stops being scheduled writes no row, so JobRunHealth counts it
// nowhere and the daily digest keeps announcing "all jobs succeeded" while, say,
// the backup has not run for days. Absence of rows is the only trace, so it has
// to be queried deliberately.
//
// Jobs with no row inside the lookback window are ignored on purpose: a name
// that never ran here was never configured for this install, and reporting it
// forever would be pure noise. The caller therefore wants a lookback close to
// the job_runs retention (14 days by default) — beyond that the evidence is
// deleted and the silence is unknowable.
func (s *DB) SilentJobs(now time.Time, lookback, staleAfter time.Duration, limit int) ([]SilentJob, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if lookback <= 0 {
		lookback = 14 * 24 * time.Hour
	}
	if staleAfter <= 0 {
		staleAfter = 36 * time.Hour
	}
	if limit <= 0 {
		limit = 5
	}
	if limit > 50 {
		limit = 50
	}
	rows, err := s.Query(
		`SELECT job, MAX(started_at)
		 FROM job_runs
		 WHERE julianday(started_at) >= julianday(?)
		 GROUP BY job
		 HAVING julianday(MAX(started_at)) < julianday(?)
		 ORDER BY MAX(started_at) ASC
		 LIMIT ?`,
		sqliteUTC(now.Add(-lookback)), sqliteUTC(now.Add(-staleAfter)), limit,
	)
	if err != nil {
		return nil, fmt.Errorf("silent jobs: %w", err)
	}
	defer rows.Close()
	out := make([]SilentJob, 0, limit)
	for rows.Next() {
		var sj SilentJob
		var last string
		if err := rows.Scan(&sj.Job, &last); err != nil {
			return nil, fmt.Errorf("silent jobs scan: %w", err)
		}
		// A row we cannot parse cannot be aged, and reporting "0 小时未运行"
		// would read as a healthy job; skip it rather than lie.
		t, err := time.ParseInLocation(jobRunLayout, last, time.UTC)
		if err != nil {
			continue
		}
		sj.LastRunAt = t
		out = append(out, sj)
	}
	return out, rows.Err()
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
