package store

import (
	"fmt"
	"sort"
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

	// Sum per session but only over the current page: the sort order does not
	// depend on usage, so aggregating the usage of every session first was
	// wasted work (the pure-Go sqlite driver made the old CTE chain ~200ms).
	// error_count counts failed *requests*, not failover attempts: a request
	// that walked several channels produced one row per attempt (superseded
	// rows carry merged_into), so summing raw statuses made sessions report
	// more errors than requests (e.g. 1 request / 3 errors). Only the surviving
	// row (merged_into IS NULL) decides the outcome, and it follows the console
	// failure rules: client 400/422 and canceled/pending delivery do not count.
	pageQuery := `SELECT session_key,
		COUNT(DISTINCT request_id) AS req_count,
		SUM(CASE WHEN merged_into IS NULL AND (status >= 400 OR error_brief <> '')
			AND ` + clientErrorPredicate + ` AND ` + canceledOutcomePredicate + ` THEN 1 ELSE 0 END) AS error_count,
		GROUP_CONCAT(DISTINCT CASE WHEN channel_id > 0 THEN channel_id END) AS channel_ids,
		GROUP_CONCAT(DISTINCT model) AS models,
		MIN(created_at) AS first_at, MAX(created_at) AS last_at
	FROM proxy_logs WHERE ` + where + `
	GROUP BY session_key
	ORDER BY last_at DESC, session_key ASC
	LIMIT ? OFFSET ?`
	pageArgs := append(append([]any{}, args...), limit, f.Offset)
	rows, err := s.db.Query(pageQuery, pageArgs...)
	if err != nil {
		return nil, 0, fmt.Errorf("sessions list: %w", err)
	}
	defer rows.Close()
	out := make([]SessionSummary, 0, limit)
	keys := make([]string, 0, limit)
	for rows.Next() {
		var item SessionSummary
		var channelsCSV, modelsCSV, firstAt, lastAt string
		if err := rows.Scan(
			&item.SessionKey, &item.RequestCount, &item.ErrorCount,
			&channelsCSV, &modelsCSV, &firstAt, &lastAt,
		); err != nil {
			return nil, 0, fmt.Errorf("sessions scan: %w", err)
		}
		if item.ChannelIDs, err = parseIntCSV(channelsCSV); err != nil {
			return nil, 0, err
		}
		sort.Slice(item.ChannelIDs, func(a, b int) bool { return item.ChannelIDs[a] < item.ChannelIDs[b] })
		item.Models = parseStringCSV(modelsCSV)
		sort.Strings(item.Models)
		if t, err := parseSQLiteTime(firstAt); err == nil {
			item.FirstAt = t
		}
		if t, err := parseSQLiteTime(lastAt); err == nil {
			item.LastAt = t
		}
		out = append(out, item)
		keys = append(keys, item.SessionKey)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if len(keys) == 0 {
		return out, total, nil
	}
	usage, err := s.sessionUsage(keys, where, args)
	if err != nil {
		return nil, 0, err
	}
	for i := range out {
		agg, ok := usage[out[i].SessionKey]
		if !ok {
			continue
		}
		out[i].PromptTokens = agg.promptTokens
		out[i].CompletionTokens = agg.completionTokens
		out[i].TotalTokens = agg.totalTokens
		out[i].CacheReadTokens = agg.cacheReadTokens
		out[i].CacheCreationTokens = agg.cacheCreationTokens
		out[i].Cost = agg.cost
	}
	return out, total, nil
}

type sessionUsageAgg struct {
	promptTokens        int64
	completionTokens    int64
	totalTokens         int64
	cacheReadTokens     int64
	cacheCreationTokens int64
	cost                float64
}

// sessionUsage sums billed usage for the given session keys. Usage is joined
// through request_id (deduplicated by MIN(session_key)) so a request that
// failed over across channels still counts once, matching the page filters.
func (s *ProxyLogStore) sessionUsage(keys []string, where string, filterArgs []any) (map[string]sessionUsageAgg, error) {
	placeholders := make([]string, len(keys))
	args := make([]any, 0, len(keys)+len(filterArgs))
	for i, key := range keys {
		placeholders[i] = "?"
		args = append(args, key)
	}
	args = append(args, filterArgs...)
	query := `SELECT r.session_key,
		COALESCE(SUM(u.prompt_tokens), 0), COALESCE(SUM(u.completion_tokens), 0), COALESCE(SUM(u.total_tokens), 0),
		COALESCE(SUM(u.cache_read_tokens), 0), COALESCE(SUM(u.cache_creation_tokens), 0), COALESCE(SUM(u.cost), 0)
	FROM (
		SELECT request_id, MIN(session_key) AS session_key
		FROM proxy_logs
		WHERE session_key IN (` + strings.Join(placeholders, ",") + `) AND ` + where + `
		GROUP BY request_id
	) r
	LEFT JOIN usage_records u ON u.request_id = r.request_id
	GROUP BY r.session_key`
	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("sessions usage: %w", err)
	}
	defer rows.Close()
	out := make(map[string]sessionUsageAgg, len(keys))
	for rows.Next() {
		var key string
		var agg sessionUsageAgg
		if err := rows.Scan(&key, &agg.promptTokens, &agg.completionTokens, &agg.totalTokens,
			&agg.cacheReadTokens, &agg.cacheCreationTokens, &agg.cost); err != nil {
			return nil, fmt.Errorf("sessions usage scan: %w", err)
		}
		out[key] = agg
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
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
