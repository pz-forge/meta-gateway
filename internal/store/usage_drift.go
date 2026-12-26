package store

import "fmt"

// TokenDriftRow is one channel's share of the token-accounting drift reported by
// UsageBillingSummary: rows whose total_tokens does not equal prompt+completion.
type TokenDriftRow struct {
	ChannelID   int64 `json:"channel_id"`
	Records     int64 `json:"records"`
	DriftTokens int64 `json:"drift_tokens"`
}

// TokenDriftByChannel answers the question the aggregate raises — who is
// reporting totals that do not add up. The summary says how much drift there is;
// this says which channel to look at, because an upstream that is consistently
// short (production had one reporting total = prompt+completion-7 on every
// request) is a single channel's quirk, not a gateway-wide accounting problem.
func (db *DB) TokenDriftByChannel(days, limit int) ([]TokenDriftRow, error) {
	if limit <= 0 {
		limit = 5
	}
	rows, err := db.Query(`
		SELECT COALESCE(channel_id, 0),
		       COUNT(*),
		       COALESCE(SUM(ABS(COALESCE(total_tokens, 0) - COALESCE(prompt_tokens, 0) - COALESCE(completion_tokens, 0))), 0)
		FROM usage_records
		WHERE created_at >= datetime('now', ?)
		  AND COALESCE(cache_read_tokens, 0) = 0
		  AND COALESCE(cache_creation_tokens, 0) = 0
		  AND COALESCE(total_tokens, 0) <> COALESCE(prompt_tokens, 0) + COALESCE(completion_tokens, 0)
		GROUP BY 1
		ORDER BY 3 DESC, 2 DESC
		LIMIT ?`, fmt.Sprintf("-%d days", days), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]TokenDriftRow, 0, limit)
	for rows.Next() {
		var r TokenDriftRow
		if err := rows.Scan(&r.ChannelID, &r.Records, &r.DriftTokens); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
