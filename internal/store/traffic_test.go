package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/store"
)

// TestTrafficAvailabilityExcludesClientErrors verifies the zero-cost
// availability signal does not count client-caused 400/422 responses as channel
// failures, matching the console failure-rate rules. A channel that only saw
// malformed client requests must still read as 100% available.
func TestTrafficAvailabilityExcludesClientErrors(t *testing.T) {
	db := openTestDB(t)
	seed := func(req string, channel int64, status int, outcome, brief string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, member_id, model, upstream_model, status, completion_outcome, error_brief, request_kind, created_at) VALUES (?, ?, 0, 'm', 'm', ?, ?, ?, 'traffic', datetime('now'))`, req, channel, status, outcome, brief); err != nil {
			t.Fatal(err)
		}
	}
	// channel 5: one client 400 + one success -> 0 failures.
	seed("c5-400", 5, 400, "failed", "invalid_request")
	seed("c5-ok", 5, 200, "ok", "")
	// channel 6: one client 422 + one real upstream 502 -> 1 failure.
	seed("c6-422", 6, 422, "failed", "invalid_request")
	seed("c6-502", 6, 502, "failed", "upstream_status_502")
	// client cancel is excluded from samples entirely.
	seed("c6-cancel", 6, 499, "canceled", "client_canceled")

	// channel 7: a promoted failover row from a deleted channel — the request was
	// delivered elsewhere, but this channel's attempt really did return 429, so
	// the availability ratio must count it. Otherwise a channel that only ever
	// failed reads as healthy.
	seed("c7-429-delivered", 7, 429, "delivered_elsewhere", "upstream_status_429")
	seed("c7-ok", 7, 200, "ok", "")

	stats, err := db.TrafficAvailability(time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	s5 := stats[store.TrafficKey(5, "m")]
	if s5.Samples != 2 || s5.Failures != 0 || s5.Ratio != 1 {
		t.Fatalf("channel 5 = %+v, want samples=2 failures=0 ratio=1", s5)
	}
	s6 := stats[store.TrafficKey(6, "m")]
	if s6.Samples != 2 || s6.Failures != 1 || s6.Ratio != 0.5 {
		t.Fatalf("channel 6 = %+v, want samples=2 failures=1 ratio=0.5", s6)
	}
	s7 := stats[store.TrafficKey(7, "m")]
	if s7.Samples != 2 || s7.Failures != 1 || s7.Ratio != 0.5 {
		t.Fatalf("channel 7 = %+v, want samples=2 failures=1 ratio=0.5 (delivered_elsewhere still counts as a channel failure)", s7)
	}
}
