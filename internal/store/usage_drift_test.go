package store_test

import (
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// The billing summary says how much token drift there is; this says who caused
// it. Production had one upstream reporting total = prompt+completion-7 on every
// single request, which is a per-channel quirk worth naming rather than leaving
// as one install-wide number.
func TestTokenDriftByChannelNamesTheOffender(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	seed := func(id string, channel int64, prompt, completion, total int) {
		if _, err := db.Usage.Insert(&domain.UsageRecord{
			RequestID: id, ChannelID: channel, Model: "m", Path: "chat/completions",
			PromptTokens: prompt, CompletionTokens: completion, TotalTokens: total,
			Status: 200, Cost: 0.01,
		}); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}

	seed("honest", 7, 100, 10, 110)   // channel 7 adds up, must not appear
	seed("short-a", 33, 100, 10, 103) // channel 33 is 7 short twice
	seed("short-b", 33, 50, 5, 48)
	seed("fat", 3, 100, 10, 300) // channel 3 inflates by 190

	// A channel that bills cache reads separately is allowed a total above
	// prompt+completion, so it must not be named as an offender — the drill-down
	// has to use the same rule as the total it explains.
	if _, err := db.Usage.Insert(&domain.UsageRecord{
		RequestID: "cached", ChannelID: 9, Model: "m", Path: "chat/completions",
		PromptTokens: 100, CompletionTokens: 10, TotalTokens: 900,
		CacheReadTokens: 40, Status: 200, Cost: 0.01,
	}); err != nil {
		t.Fatalf("seed cached: %v", err)
	}

	rows, err := db.TokenDriftByChannel(7, 5)
	if err != nil {
		t.Fatalf("drift by channel: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("channels with drift = %d (%+v), want 2", len(rows), rows)
	}
	if rows[0].ChannelID != 3 || rows[0].Records != 1 || rows[0].DriftTokens != 190 {
		t.Fatalf("top offender = %+v, want channel 3 with 190 tokens", rows[0])
	}
	if rows[1].ChannelID != 33 || rows[1].Records != 2 || rows[1].DriftTokens != 14 {
		t.Fatalf("second offender = %+v, want channel 33 with 2 rows / 14 tokens", rows[1])
	}
}
