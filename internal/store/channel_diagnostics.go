package store

import (
	"fmt"
	"sort"
	"strings"
)

// ChannelModelDiagnostics aggregates timeout/error signals and latency
// percentiles for one channel and model over a recent window.
type ChannelModelDiagnostics struct {
	ChannelID           int64  `json:"channel_id"`
	Model               string `json:"model"`
	Requests            int64  `json:"requests"`
	Errors              int64  `json:"errors"`
	HeaderTimeouts      int64  `json:"header_timeouts"`
	FirstByteTimeouts   int64  `json:"first_byte_timeouts"`
	StreamInterruptions int64  `json:"stream_interruptions"`
	EmptyResponses      int64  `json:"empty_responses"`
	FirstByteP50Ms      int    `json:"first_byte_p50_ms"`
	FirstByteP95Ms      int    `json:"first_byte_p95_ms"`
	NonStreamP95Ms      int    `json:"non_stream_p95_ms"`
	LastErrorBrief      string `json:"last_error_brief,omitempty"`
}

type channelDiagnosticsAcc struct {
	item        ChannelModelDiagnostics
	firstByteMs []int
	nonStreamMs []int
}

// ChannelModelDiagnostics scans recent proxy logs for one channel and groups
// header timeouts, first-byte timeouts, stream interruptions, empty responses
// and latency percentiles by upstream model.
func (db *DB) ChannelModelDiagnostics(channelID int64, days int) ([]ChannelModelDiagnostics, error) {
	if days <= 0 {
		days = 7
	}
	if days > 90 {
		days = 90
	}
	rows, err := db.Query(`SELECT model, stream, status, COALESCE(error_brief,''), COALESCE(error_detail,''),
		COALESCE(completion_outcome,''), first_byte_ms, total_ms, latency_ms
		FROM proxy_logs
		WHERE channel_id = ? AND created_at >= datetime('now', ?) AND model <> ''
		ORDER BY id ASC LIMIT 200000`, channelID, fmt.Sprintf("-%d days", days))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	accs := make(map[string]*channelDiagnosticsAcc)
	for rows.Next() {
		var (
			model, brief, detail, outcome string
			stream, status                int
			firstByte, totalMs, latencyMs int
		)
		if err := rows.Scan(&model, &stream, &status, &brief, &detail, &outcome, &firstByte, &totalMs, &latencyMs); err != nil {
			return nil, err
		}
		acc := accs[model]
		if acc == nil {
			acc = &channelDiagnosticsAcc{item: ChannelModelDiagnostics{ChannelID: channelID, Model: model}}
			accs[model] = acc
		}
		acc.item.Requests++
		if status >= 400 || outcome == "failed" {
			acc.item.Errors++
			if brief != "" {
				acc.item.LastErrorBrief = brief
			}
		}
		switch {
		case brief == "transport" && isHeaderTimeoutDetail(detail):
			acc.item.HeaderTimeouts++
		case brief == "stream_interrupted" && strings.Contains(strings.ToLower(detail), "first byte timeout"):
			acc.item.FirstByteTimeouts++
		case brief == "stream_interrupted":
			acc.item.StreamInterruptions++
		case brief == "empty_response":
			acc.item.EmptyResponses++
		}
		if stream != 0 {
			if firstByte > 0 {
				acc.firstByteMs = append(acc.firstByteMs, firstByte)
			}
		} else {
			ms := totalMs
			if ms <= 0 {
				ms = latencyMs
			}
			if ms > 0 {
				acc.nonStreamMs = append(acc.nonStreamMs, ms)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]ChannelModelDiagnostics, 0, len(accs))
	for _, acc := range accs {
		acc.item.FirstByteP50Ms = percentileMs(acc.firstByteMs, 50)
		acc.item.FirstByteP95Ms = percentileMs(acc.firstByteMs, 95)
		acc.item.NonStreamP95Ms = percentileMs(acc.nonStreamMs, 95)
		out = append(out, acc.item)
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].Requests != out[j].Requests {
			return out[i].Requests > out[j].Requests
		}
		return out[i].Model < out[j].Model
	})
	return out, nil
}

func isHeaderTimeoutDetail(detail string) bool {
	lower := strings.ToLower(detail)
	return strings.Contains(lower, "timeout awaiting response headers") ||
		strings.Contains(lower, "client.timeout exceeded while awaiting headers")
}

func percentileMs(values []int, p int) int {
	if len(values) == 0 {
		return 0
	}
	sort.Ints(values)
	idx := (p*len(values) + 99) / 100
	if idx < 1 {
		idx = 1
	}
	if idx > len(values) {
		idx = len(values)
	}
	return values[idx-1]
}
