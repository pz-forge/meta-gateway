package store

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// SessionFilter filters the session (conversation/thread) rollup view.
type SessionFilter struct {
	Since  *time.Time
	Until  *time.Time
	Query  string
	Limit  int
	Offset int
}

// SessionSummary rolls up all relay traffic sharing a proxy_logs.session_key.
type SessionSummary struct {
	SessionKey          string    `json:"session_key"`
	RequestCount        int       `json:"request_count"`
	ErrorCount          int       `json:"error_count"`
	PromptTokens        int64     `json:"prompt_tokens"`
	CompletionTokens    int64     `json:"completion_tokens"`
	TotalTokens         int64     `json:"total_tokens"`
	CacheReadTokens     int64     `json:"cache_read_tokens"`
	CacheCreationTokens int64     `json:"cache_creation_tokens"`
	Cost                float64   `json:"cost"`
	ChannelIDs          []int64   `json:"channel_ids"`
	Models              []string  `json:"models"`
	FirstAt             time.Time `json:"first_at"`
	LastAt              time.Time `json:"last_at"`
}

// ListSessions aggregates proxy usage by session_key. Usage is joined through
// request_id so cache savings, cost and tokens line up with the session even
// when failover created several proxy_logs attempts for one request.
func (s *ProxyLogStore) ListSessions(f SessionFilter) ([]SessionSummary, int, error) {
	limit := f.Limit
	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	base := []string{"session_key <> ''"}
	args := []any{}
	if clauses, rangeArgs := createdRange("created_at", f.Since, f.Until); len(clauses) > 0 {
		base = append(base, clauses...)
		args = append(args, rangeArgs...)
	}
	if q := strings.TrimSpace(f.Query); q != "" {
		base = append(base, "session_key LIKE ?")
		args = append(args, "%"+q+"%")
	}
	where := strings.Join(base, " AND ")

	var total int
	if err := s.db.QueryRow(`SELECT COUNT(DISTINCT session_key) FROM proxy_logs WHERE `+where, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("sessions count: %w", err)
	}

	query := `WITH req AS (
		SELECT request_id, MIN(session_key) AS session_key, MIN(created_at) AS first_at, MAX(created_at) AS last_at
		FROM proxy_logs WHERE ` + where + `
		GROUP BY request_id
	),
	sess AS (
		SELECT session_key, COUNT(*) AS req_count, MIN(first_at) AS first_at, MAX(last_at) AS last_at
		FROM req GROUP BY session_key
	),
	pl AS (
		SELECT r.session_key,
		       SUM(CASE WHEN p.status >= 400 THEN 1 ELSE 0 END) AS error_count,
		       GROUP_CONCAT(DISTINCT CASE WHEN p.channel_id > 0 THEN p.channel_id END) AS channel_ids,
		       GROUP_CONCAT(DISTINCT p.model) AS models
		FROM req r JOIN proxy_logs p ON p.request_id = r.request_id
		GROUP BY r.session_key
	),
	us AS (
		SELECT r.session_key,
		       COALESCE(SUM(u.prompt_tokens), 0) AS prompt_tokens,
		       COALESCE(SUM(u.completion_tokens), 0) AS completion_tokens,
		       COALESCE(SUM(u.total_tokens), 0) AS total_tokens,
		       COALESCE(SUM(u.cache_read_tokens), 0) AS cache_read_tokens,
		       COALESCE(SUM(u.cache_creation_tokens), 0) AS cache_creation_tokens,
		       COALESCE(SUM(u.cost), 0) AS cost
		FROM req r LEFT JOIN usage_records u ON u.request_id = r.request_id
		GROUP BY r.session_key
	)
	SELECT s.session_key, s.req_count, COALESCE(p.error_count, 0),
	       COALESCE(u.prompt_tokens, 0), COALESCE(u.completion_tokens, 0), COALESCE(u.total_tokens, 0),
	       COALESCE(u.cache_read_tokens, 0), COALESCE(u.cache_creation_tokens, 0), COALESCE(u.cost, 0),
	       COALESCE(p.channel_ids, ''), COALESCE(p.models, ''), s.first_at, s.last_at
	FROM sess s
	LEFT JOIN pl p ON p.session_key = s.session_key
	LEFT JOIN us u ON u.session_key = s.session_key
	ORDER BY s.last_at DESC, s.session_key ASC
	LIMIT ? OFFSET ?`
	args = append(args, limit, f.Offset)
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, 0, fmt.Errorf("sessions list: %w", err)
	}
	defer rows.Close()
	out := make([]SessionSummary, 0, limit)
	for rows.Next() {
		var item SessionSummary
		var channelsCSV, modelsCSV, firstAt, lastAt string
		if err := rows.Scan(
			&item.SessionKey, &item.RequestCount, &item.ErrorCount,
			&item.PromptTokens, &item.CompletionTokens, &item.TotalTokens,
			&item.CacheReadTokens, &item.CacheCreationTokens, &item.Cost,
			&channelsCSV, &modelsCSV, &firstAt, &lastAt,
		); err != nil {
			return nil, 0, fmt.Errorf("sessions scan: %w", err)
		}
		if item.ChannelIDs, err = parseIntCSV(channelsCSV); err != nil {
			return nil, 0, err
		}
		item.Models = parseStringCSV(modelsCSV)
		if t, err := parseSQLiteTime(firstAt); err == nil {
			item.FirstAt = t
		}
		if t, err := parseSQLiteTime(lastAt); err == nil {
			item.LastAt = t
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return out, total, nil
}

func parseIntCSV(csv string) ([]int64, error) {
	csv = strings.TrimSpace(csv)
	if csv == "" {
		return []int64{}, nil
	}
	parts := strings.Split(csv, ",")
	out := make([]int64, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.ParseInt(p, 10, 64)
		if err != nil {
			// GROUP_CONCAT(DISTINCT ...) on an empty/NULL mix can yield empty
			// tokens; ignore only blank values and surface real corruption.
			return nil, fmt.Errorf("sessions channel id %q: %w", p, err)
		}
		out = append(out, n)
	}
	return out, nil
}

func parseStringCSV(csv string) []string {
	csv = strings.TrimSpace(csv)
	if csv == "" {
		return []string{}
	}
	parts := strings.Split(csv, ",")
	out := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		out = append(out, p)
	}
	return out
}
