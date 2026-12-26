package store_test

import (
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// Some upstreams answer with a total_tokens that does not add up to
// prompt+completion. The row still gets a cost, so the number on the billing
// screen quietly disagrees with the tokens that were metered. The drift was only
// visible by opening the database, so the summary now reports it per status.
func TestUsageBillingSummaryReportsTokenDrift(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	seed := func(id string, prompt, completion, total int) {
		if _, err := db.Usage.Insert(&domain.UsageRecord{
			RequestID: id, ChannelID: 1, Model: "m", Path: "chat/completions",
			PromptTokens: prompt, CompletionTokens: completion, TotalTokens: total,
			Status: 200, Cost: 0.01,
		}); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}

	seed("honest", 100, 10, 110) // adds up
	seed("lying", 100, 10, 999)  // upstream inflated the total
	seed("missing", 100, 10, 0)  // no total reported at all

	// Cache-bearing rows are not comparable: an upstream that bills cache reads
	// separately may legitimately report a total above prompt+completion, which
	// is exactly what usage.Tokens.TotalDrift already says. Counting them made
	// 72% of the reported drift rows that were never misreported.
	if _, err := db.Usage.Insert(&domain.UsageRecord{
		RequestID: "cached", ChannelID: 1, Model: "m", Path: "chat/completions",
		PromptTokens: 100, CompletionTokens: 10, TotalTokens: 999,
		CacheReadTokens: 50, Status: 200, Cost: 0.01,
	}); err != nil {
		t.Fatalf("seed cached: %v", err)
	}

	rows, err := db.UsageBillingSummary(7)
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	var records, driftRecords, driftTokens int64
	for _, row := range rows {
		records += row.Records
		driftRecords += row.DriftRecords
		driftTokens += row.DriftTokens
	}
	if records != 4 {
		t.Fatalf("records = %d, want 4", records)
	}
	if driftRecords != 2 {
		t.Fatalf("drift records = %d, want 2 (the inflated and the missing total; the cache row is not comparable)", driftRecords)
	}
	// inflated: 999-110 = 889; missing: 110-0 = 110.
	if driftTokens != 999 {
		t.Fatalf("drift tokens = %d, want 999", driftTokens)
	}
}
