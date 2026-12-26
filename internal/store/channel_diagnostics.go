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
	RateLimited         int64  `json:"rate_limited"`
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
// channelDiagnosticsRowLimit caps how many recent rows per channel a single
// diagnostics call samples. A var (not a const) so tests can exercise the cap
// with a handful of rows instead of inserting 200k.
var channelDiagnosticsRowLimit = 200000

func (db *DB) ChannelModelDiagnostics(channelID int64, days int) ([]ChannelModelDiagnostics, error) {
	if days <= 0 {
		days = 7
	}
	if days > 90 {
		days = 90
	}
	rows, err := db.Query(fmt.Sprintf(`SELECT model, stream, status, COALESCE(error_brief,''), COALESCE(error_detail,''),
		COALESCE(completion_outcome,''), first_byte_ms, total_ms, latency_ms
		FROM proxy_logs
		WHERE channel_id = ? AND created_at >= datetime('now', ?) AND model <> ''
		ORDER BY id DESC LIMIT %d`, channelDiagnosticsRowLimit), channelID, fmt.Sprintf("-%d days", days))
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
		if diagnosticCountsAsError(status, outcome) {
			acc.item.Errors++
			// Rows come newest-first, so the first non-empty brief is the
			// latest real channel error.
			if brief != "" && acc.item.LastErrorBrief == "" {
				acc.item.LastErrorBrief = brief
			}
			// Classification counters are channel-fault buckets too: a
			// client-canceled request often surfaces as
			// "stream_interrupted / context canceled" and must not be
			// reported as an upstream interruption.
			switch {
			case status == 429 || brief == "upstream_status_429":
				acc.item.RateLimited++
			case brief == "transport" && isHeaderTimeoutDetail(detail):
				acc.item.HeaderTimeouts++
			case brief == "stream_interrupted" && strings.Contains(strings.ToLower(detail), "first byte timeout"):
				acc.item.FirstByteTimeouts++
			case brief == "stream_interrupted" || brief == "stream_error_frame":
				acc.item.StreamInterruptions++
			case brief == "empty_response":
				acc.item.EmptyResponses++
			}
		}
		// Latency percentiles describe how fast the channel answers
		// successful requests. Error responses and client cancellations
		// used to be sampled too and skewed the card: one 60s transport
		// timeout made channel 32's non-stream P95 read 60001ms while its
		// successful responses sat at 28568ms, and channel 14 showed a
		// P95 built from a single 429 with no successful sample at all.
		// llm-d-router #5283 fixed the same skew in its latency producer.
		if status < 400 && outcome != "failed" && outcome != "canceled" && outcome != "pending" {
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

// diagnosticCountsAsError matches the failure statistics used by the channel
// list/alerts: client-canceled requests (outcome canceled/pending) and
// malformed-client responses (400/422) are not channel faults. Counting them
// here made the diagnostics card show e.g. 499 client_canceled or 400
// invalid_request as channel errors and pushed the real upstream error out of
// last_error_brief.
func diagnosticCountsAsError(status int, outcome string) bool {
	if outcome == "canceled" || outcome == "pending" {
		return false
	}
	if status == 400 || status == 422 {
		return false
	}
	// A promoted failover row (see deliveredElsewhereOutcome) keeps the status of
	// the attempt this channel actually produced. This card answers "how is this
	// channel doing", and the attempt here really did fail with that status, so it
	// counts — same as the channel fail-rate screen (failedDeliveryPredicate) and
	// the availability ratio. Only request-level screens skip it, because there
	// the delivery counted once, elsewhere. Exempting it here made the two cards on
	// one page disagree: a channel with seven 429 attempts showed zero errors on
	// diagnostics while the fail-rate column showed 0% available.
	return status >= 400 || outcome == "failed"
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
