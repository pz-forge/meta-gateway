package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// TestFailoverSourcesCountEveryHopOfAChain pins the fix for merged_into chains.
//
// MarkSuperseded used to re-point only the rows still pointing at nothing, which
// left 1 -> 2 -> 3 chains behind. TopFailoverSources and FailoverAbsorbed read
// the superseded attempts with "x.merged_into = pl.id", so a three-channel walk
// only ever joined its last hop and reported one absorbed failover where the
// request actually walked away from two channels. Flattening the pointers onto
// the survivor makes both numbers match the walk the console shows.
func TestFailoverSourcesCountEveryHopOfAChain(t *testing.T) {
	db := openTestDB(t)
	requestID := "req-chain-003"
	for _, hop := range []struct {
		channel int64
		status  int
	}{{41, 429}, {42, 502}, {43, 200}} {
		recordAttempt(t, db, &domain.ProxyLog{
			RequestID: requestID, ChannelID: hop.channel, Model: "gpt-4o", Status: hop.status,
		})
	}

	since := time.Now().Add(-time.Hour)
	if absorbed, err := db.ProxyLog.FailoverAbsorbed(since); err != nil {
		t.Fatalf("FailoverAbsorbed: %v", err)
	} else if absorbed != 2 {
		t.Fatalf("absorbed = %d, want 2 (a 41->42->43 walk leaves two channels behind)", absorbed)
	}

	sources, err := db.ProxyLog.TopFailoverSources(since, 10)
	if err != nil {
		t.Fatalf("TopFailoverSources: %v", err)
	}
	got := map[int64]int{}
	for _, source := range sources {
		got[source.ChannelID] = source.Failed
	}
	want := map[int64]int{41: 1, 42: 1}
	if len(got) != len(want) {
		t.Fatalf("sources = %+v, want %+v", got, want)
	}
	for channel, count := range want {
		if got[channel] != count {
			t.Fatalf("channel %d = %d failovers, want %d (sources %+v)", channel, got[channel], count, got)
		}
	}

	// One request must still read as one row, and the chain must keep all hops.
	rows, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 50})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 || len(rows[0].Attempts) != 3 {
		t.Fatalf("rows = %d, attempts = %d, want 1 row with 3 hops", len(rows), len(rows[0].Attempts))
	}
	if !rows[0].Attempts[2].Final {
		t.Fatal("the last hop must be the survivor")
	}
}

// TestMarkSupersededIgnoresForeignKeepID pins the guard: re-pointing a request's
// rows at another request's row would answer to a request_id they do not carry,
// dropping them out of every chain query. A mismatched keepID must therefore
// change nothing, and both requests must keep reading as they did before.
func TestMarkSupersededIgnoresForeignKeepID(t *testing.T) {
	db := openTestDB(t)

	for _, hop := range []struct {
		channel int64
		status  int
	}{{61, 429}, {62, 200}} {
		recordAttempt(t, db, &domain.ProxyLog{
			RequestID: "req-mine", ChannelID: hop.channel, Model: "gpt-4o", Status: hop.status,
		})
	}
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-foreign", ChannelID: 63, Model: "gpt-4o", Status: 200,
	})

	roots, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 50})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	byRequest := map[string]domain.ProxyLog{}
	for _, row := range roots {
		byRequest[row.RequestID] = row
	}
	foreign, ok := byRequest["req-foreign"]
	if !ok {
		t.Fatal("foreign request vanished before the call")
	}

	// The wrong request's row must not become a merge target.
	if err := db.ProxyLog.MarkSuperseded("req-mine", foreign.ID); err != nil {
		t.Fatalf("MarkSuperseded: %v", err)
	}

	roots, err = db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 50})
	if err != nil {
		t.Fatalf("list after: %v", err)
	}
	byRequest = map[string]domain.ProxyLog{}
	for _, row := range roots {
		byRequest[row.RequestID] = row
	}
	if mine, ok := byRequest["req-mine"]; !ok || len(mine.Attempts) != 2 {
		t.Fatalf("req-mine = %+v (present %v), want one row with 2 hops", mine, ok)
	}
	if foreign, ok := byRequest["req-foreign"]; !ok || len(foreign.Attempts) != 1 {
		t.Fatalf("req-foreign = %+v (present %v), want one row with 1 hop", foreign, ok)
	}
}
