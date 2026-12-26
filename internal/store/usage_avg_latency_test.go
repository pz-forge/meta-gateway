package store_test

import (
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// The console prints OkCount and AvgLatencyMs side by side, so they have to
// describe the same population. A 2xx row with completion_outcome 'failed' is a
// stream cut off after the headers went out: the summary already books it as a
// server error, so averaging it in made "success latency" reflect requests the
// dashboard calls failed — and those are the slow ones (20s+ against 5s), so a
// channel that started breaking streams inflated its own success latency.
func TestAvgLatencyCountsOnlyTheAnswersThatSucceeded(t *testing.T) {
	db := openTestDB(t)

	// The one request that really succeeded.
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-ok", ChannelID: 7, Model: "gpt-4o", Status: 200, LatencyMs: 1000,
	})
	// Headers out, stream cut: counted in ServerErrorCount, so it must not lend
	// its 20s to the success latency.
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-cut", ChannelID: 7, Model: "gpt-4o", Status: 200,
		CompletionOutcome: "failed", LatencyMs: 20000,
	})
	// A walk where both hops answered 2xx: the absorbed row is not a second
	// answer for the same request.
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-walk", ChannelID: 11, Model: "gpt-4o", Status: 200, LatencyMs: 5000,
	})
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-walk", ChannelID: 12, Model: "gpt-4o", Status: 200, LatencyMs: 1000,
	})
	// Never answered.
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-err", ChannelID: 11, Model: "gpt-4o", Status: 500, LatencyMs: 4000,
	})

	if _, err := db.Usage.Insert(&domain.UsageRecord{
		RequestID: "req-ok", ChannelID: 7, Model: "gpt-4o", Path: "chat/completions",
		TotalTokens: 10, Status: 200, Cost: 0.01,
	}); err != nil {
		t.Fatalf("seed usage: %v", err)
	}

	summary, err := db.Usage.SummaryRange(store.UsageScope{}, nil, nil)
	if err != nil {
		t.Fatalf("summary range: %v", err)
	}
	if summary.OkCount != 1 {
		t.Fatalf("ok count = %d, want 1", summary.OkCount)
	}
	if summary.AvgLatencyMs != 1000 {
		t.Fatalf("avg latency = %d, want 1000 (only the answering attempts average)", summary.AvgLatencyMs)
	}
}
