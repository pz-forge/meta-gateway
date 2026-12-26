package store

import (
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// TrafficStat is what our own relay observed for one (channel, model) pair over
// a window: how many attempts were logged and how many of them failed.
//
// This is the zero-cost availability signal. A site's own status page is the
// exception (most sites publish none), while every request we relay is already
// written to proxy_logs — so the gateway can answer "is this channel usable for
// this model" without sending a single probe request.
type TrafficStat struct {
	MemberID  int64   `json:"member_id,omitempty"`
	ChannelID int64   `json:"channel_id"`
	Model     string  `json:"model"`
	Samples   int     `json:"samples"`
	Failures  int     `json:"failures"`
	Ratio     float64 `json:"ratio"`
	// AvgFirstByteMS averages first_byte_ms over the attempts that reported one
	// (0 when none did).
	AvgFirstByteMS int `json:"avg_first_byte_ms"`
}

// TrafficKey identifies one entry of a TrafficAvailability map.
func TrafficKey(channelID int64, model string) string {
	return fmt.Sprintf("%d|%s", channelID, strings.ToLower(strings.TrimSpace(model)))
}

// TrafficAvailability aggregates proxy_logs per (channel, model) since the given
// time.
//
// The failure predicate follows the console's failure-rate rules (status >= 400
// OR a non-empty error_brief, excluding client-error responses 400/422 —
// malformed client requests are not channel outages) so the two screens do not
// disagree. Client 400/422 rows stay in Samples so the ratio reflects real
// traffic volume.
//
// The one deliberate difference is delivered_elsewhere: those rows were promoted
// by the channel-deletion repair and their request was delivered by another
// channel, so the request-level screens skip them — but this channel's own
// attempt did fail, and availability is a per-channel question. Leaving them out
// of Failures (their outcome is neither 'failed' nor empty) laundered real
// outages out of the ratio: before this was fixed, a channel with 7 attempts and
// 7 failures read as 43% available instead of 0%.
func (db *DB) TrafficAvailability(since time.Time) (map[string]TrafficStat, error) {
	rows, err := db.Query(`SELECT member_id, channel_id, COALESCE(NULLIF(upstream_model,''),model),
			COUNT(*) AS samples,
			COALESCE(SUM(CASE WHEN (completion_outcome IN ('failed', 'delivered_elsewhere') OR (completion_outcome='' AND (status<200 OR status>=300 OR error_brief<>''))) AND status NOT IN (400, 422) THEN 1 ELSE 0 END), 0) AS failures,
			COALESCE(AVG(CASE WHEN first_byte_ms > 0 THEN first_byte_ms END), 0) AS avg_first_byte
		FROM proxy_logs
		WHERE created_at >= ? AND model <> '' AND channel_id > 0 AND request_kind='traffic' AND completion_outcome NOT IN ('pending','canceled')
		GROUP BY member_id, channel_id, COALESCE(NULLIF(upstream_model,''),model)`, since.UTC().Format("2006-01-02 15:04:05"))
	if err != nil {
		return nil, fmt.Errorf("traffic availability: %w", err)
	}
	defer rows.Close()
	out := map[string]TrafficStat{}
	for rows.Next() {
		var stat TrafficStat
		var firstByte sql.NullFloat64
		if err := rows.Scan(&stat.MemberID, &stat.ChannelID, &stat.Model, &stat.Samples, &stat.Failures, &firstByte); err != nil {
			return nil, fmt.Errorf("traffic availability scan: %w", err)
		}
		if stat.Samples > 0 {
			stat.Ratio = float64(stat.Samples-stat.Failures) / float64(stat.Samples)
		}
		if firstByte.Valid {
			stat.AvgFirstByteMS = int(firstByte.Float64)
		}
		if stat.MemberID > 0 {
			out[MemberTrafficKey(stat.MemberID, stat.Model)] = stat
		} else {
			out[TrafficKey(stat.ChannelID, stat.Model)] = stat
		}
	}
	return out, rows.Err()
}

func MemberTrafficKey(id int64, model string) string {
	return "member:" + MemberAvailabilityKey(id, model)
}
