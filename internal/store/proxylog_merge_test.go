package store_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// recordAttempt walks a request through three channels; every hop inserts its
// own row and folds its predecessors into itself, which is exactly what the
// proxy's recordAttempt does.
func recordAttempt(t *testing.T, db *store.DB, row *domain.ProxyLog) {
	t.Helper()
	id, err := db.ProxyLog.Insert(row)
	if err != nil {
		t.Fatalf("insert attempt: %v", err)
	}
	row.ID = id
	if err := db.ProxyLog.MarkSuperseded(row.RequestID, id); err != nil {
		t.Fatalf("mark superseded: %v", err)
	}
}

// TestProxyLogMergeCollapsesFailoverChain is the contract the console depends
// on: one request that failed over twice shows up as ONE row, and that row
// carries the whole walk in order — which channel was tried, what it answered,
// and which hop the client's answer finally came from.
func TestProxyLogMergeCollapsesFailoverChain(t *testing.T) {
	db := openTestDB(t)
	requestID := "req-failover-001"
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: requestID, ChannelID: 11, Model: "gpt-4o", Status: 429,
		ErrorBrief: "upstream_429", ErrorDetail: `{"error":{"code":"rate_limited"}}`,
		LatencyMs: 120,
	})
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: requestID, ChannelID: 12, Model: "gpt-4o", UpstreamModel: "gpt-4o-2024",
		Status: 502, ErrorBrief: "upstream_5xx", ErrorDetail: "bad gateway from origin",
		LatencyMs: 300,
	})
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: requestID, ChannelID: 13, Model: "gpt-4o", Status: 200, LatencyMs: 900,
		TotalTokens: 42,
	})

	rows, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 50})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("list rows = %d, want 1: one request must read as one row", len(rows))
	}
	row := rows[0]
	if row.ChannelID != 13 || row.Status != 200 {
		t.Fatalf("row = channel %d status %d, want the final attempt (13/200)", row.ChannelID, row.Status)
	}
	if len(row.Attempts) != 3 {
		t.Fatalf("chain hops = %d, want 3", len(row.Attempts))
	}
	if row.AttemptsTruncated {
		t.Fatal("a three-hop chain must not be flagged truncated")
	}
	wantStatuses := []int{429, 502, 200}
	wantChannels := []int64{11, 12, 13}
	for i, hop := range row.Attempts {
		if hop.Status != wantStatuses[i] || hop.ChannelID != wantChannels[i] {
			t.Fatalf("hop %d = channel %d status %d, want channel %d status %d",
				i, hop.ChannelID, hop.Status, wantChannels[i], wantStatuses[i])
		}
		if hop.Final != (i == 2) {
			t.Fatalf("hop %d final = %v, want %v", i, hop.Final, i == 2)
		}
	}
	if row.Attempts[1].UpstreamModel != "gpt-4o-2024" {
		t.Fatalf("hop 1 upstream_model = %q, want the mapped name", row.Attempts[1].UpstreamModel)
	}
	if row.Attempts[0].ErrorDetail != `{"error":{"code":"rate_limited"}}` {
		t.Fatalf("hop 0 error_detail = %q, want the upstream's own text", row.Attempts[0].ErrorDetail)
	}

	// The dashboard numbers must agree with the table: one request, one outcome.
	total, failed := db.ProxyLog.FailRate(time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC))
	if total != 1 || failed != 0 {
		t.Fatalf("fail rate = %d/%d, want 1/0 — counting attempts would double-count a retried request", failed, total)
	}
	if hist, err := db.ProxyLog.LatencyHistogram(100, nil, nil); err != nil {
		t.Fatalf("histogram: %v", err)
	} else if hist.Total != 1 {
		t.Fatalf("histogram total = %d, want 1 (the client waited once)", hist.Total)
	}

	// A request with no failover still gets a one-hop chain, so the console
	// never needs a "no failover happened" special case.
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-single-002", ChannelID: 21, Model: "m", Status: 200,
	})
	rows, err = db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 50})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("list rows = %d, want 2", len(rows))
	}
	for _, row := range rows {
		if row.RequestID != "req-single-002" {
			continue
		}
		if len(row.Attempts) != 1 || !row.Attempts[0].Final {
			t.Fatalf("row %s: chain = %+v, want exactly one final hop", row.RequestID, row.Attempts)
		}
	}
}

// TestProxyLogCanceledExcludedFromFailureStats: a client closing the connection
// mid-stream produces status 502 with completion_outcome='canceled'. That is
// not a channel failure and must not inflate the fail rate or show up as a
// failing channel / error brief.
func TestProxyLogCanceledExcludedFromFailureStats(t *testing.T) {
	db := openTestDB(t)
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-cancel-001", ChannelID: 31, Model: "m", Status: 502,
		ErrorBrief: "cancelled", CompletionOutcome: "canceled",
	})
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-fail-001", ChannelID: 32, Model: "m", Status: 502,
		ErrorBrief: "upstream_5xx", CompletionOutcome: "failed",
	})
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-ok-001", ChannelID: 33, Model: "m", Status: 200,
		CompletionOutcome: "ok",
	})

	since := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	total, failed := db.ProxyLog.FailRate(since)
	if total != 2 || failed != 1 {
		t.Fatalf("fail rate = %d/%d, want 1/2 (canceled row excluded)", failed, total)
	}
	channels, err := db.ProxyLog.TopFailingChannels(since, 10)
	if err != nil {
		t.Fatalf("top failing channels: %v", err)
	}
	if len(channels) != 1 || channels[0].ChannelID != 32 {
		t.Fatalf("failing channels = %+v, want only channel 32", channels)
	}
	briefs, err := db.ProxyLog.TopFailBriefs(since, 10)
	if err != nil {
		t.Fatalf("top fail briefs: %v", err)
	}
	if len(briefs) != 1 || briefs[0].Brief != "upstream_5xx" {
		t.Fatalf("fail briefs = %+v, want only upstream_5xx", briefs)
	}
	failedRows, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{FailedOnly: true, Limit: 50})
	if err != nil {
		t.Fatalf("list failed: %v", err)
	}
	if len(failedRows) != 1 || failedRows[0].RequestID != "req-fail-001" {
		t.Fatalf("failedOnly rows = %+v, want only req-fail-001", failedRows)
	}
}

// TestProxyLogSearchSpansTheChain is why the search no longer joins on the
// surviving row: the error an operator greps for is usually the one a hop
// returned BEFORE the request was retried somewhere else, and that hop has been
// merged away by then.
func TestProxyLogSearchSpansTheChain(t *testing.T) {
	db := openTestDB(t)
	requestID := "req-search-001"
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: requestID, ChannelID: 11, Model: "gpt-4o", Status: 502,
		ErrorDetail: "connection reset by peer while streaming",
	})
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: requestID, ChannelID: 12, Model: "gpt-4o", Status: 200,
	})

	for _, q := range []string{"reset by peer", "connection reset"} {
		rows, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Query: q, Limit: 50})
		if err != nil {
			t.Fatalf("search %q: %v", q, err)
		}
		if len(rows) != 1 || rows[0].RequestID != requestID {
			t.Fatalf("search %q: rows = %v, want the request found via its failed hop", q, rows)
		}
		if len(rows[0].Attempts) != 2 {
			t.Fatalf("search %q: chain = %d hops, want 2", q, len(rows[0].Attempts))
		}
	}
}

// TestProxyLogChainCapKeepsBothEnds pins the backstop: a pathological request
// cannot hand back an unbounded array. Where it did, a single log record grew
// into hundreds of megabytes in the wild. Both ends survive the cap because
// "where did it start" and "what was finally returned" are the two answers an
// operator needs.
func TestProxyLogChainCapKeepsBothEnds(t *testing.T) {
	db := openTestDB(t)
	const hops = 45
	requestID := "req-cap-001"
	for i := 0; i < hops; i++ {
		recordAttempt(t, db, &domain.ProxyLog{
			RequestID: requestID, ChannelID: int64(100 + i), Model: "m",
			Status: 502, LatencyMs: i + 1,
		})
	}
	rows, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 50})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("list rows = %d, want 1", len(rows))
	}
	row := rows[0]
	if !row.AttemptsTruncated {
		t.Fatal("a 45-hop chain must be flagged truncated")
	}
	if len(row.Attempts) != 20 {
		t.Fatalf("chain hops = %d, want the 20-hop cap", len(row.Attempts))
	}
	if row.Attempts[0].ChannelID != 100 {
		t.Fatalf("first kept hop = channel %d, want where the request started", row.Attempts[0].ChannelID)
	}
	if last := row.Attempts[len(row.Attempts)-1]; last.ChannelID != 100+hops-1 || !last.Final {
		t.Fatalf("last kept hop = channel %d final=%v, want the final answer", last.ChannelID, last.Final)
	}
}

// TestProxyLogFailoverOnlyFilter: FailoverOnly must surface exactly the
// requests that consumed more than one upstream round, and leave first-try
// requests behind.
func TestProxyLogFailoverOnlyFilter(t *testing.T) {
	db := openTestDB(t)

	// First-try success: round 1.
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-first", ChannelID: 1, Model: "gpt-4o", Status: 200, Attempt: 1,
	})
	// Failed over once: the surviving row is round 2.
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-retry", ChannelID: 2, Model: "gpt-4o", Status: 429, Attempt: 1,
	})
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-retry", ChannelID: 3, Model: "gpt-4o", Status: 200, Attempt: 2,
	})

	rows, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{FailoverOnly: true, Limit: 50})
	if err != nil {
		t.Fatalf("list failover: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("failover rows = %d, want 1", len(rows))
	}
	if rows[0].RequestID != "req-retry" || rows[0].ChannelID != 3 {
		t.Fatalf("failover row = %s/channel %d, want req-retry/3", rows[0].RequestID, rows[0].ChannelID)
	}

	// Without the filter both surviving rows are still listed.
	all, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 50})
	if err != nil {
		t.Fatalf("list all: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("all rows = %d, want 2", len(all))
	}
}

// TestFailoverRateAndSources: the reliability gauge counts requests that took
// more than one attempt, and TopFailoverSources names the channel left behind.
func TestFailoverRateAndSources(t *testing.T) {
	db := openTestDB(t)

	// One request that failed over ch1 -> ch2 (round 2 survives).
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-fo", ChannelID: 1, Model: "gpt-4o", Status: 429, Attempt: 1,
	})
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: "req-fo", ChannelID: 2, Model: "gpt-4o", Status: 200, Attempt: 2,
	})
	// Two plain first-try successes, so the denominator is three.
	for _, id := range []string{"req-a", "req-b"} {
		recordAttempt(t, db, &domain.ProxyLog{
			RequestID: id, ChannelID: 2, Model: "gpt-4o", Status: 200, Attempt: 1,
		})
	}

	since := time.Now().Add(-time.Hour)
	total, failedOver := db.ProxyLog.FailoverRate(since)
	if total != 3 || failedOver != 1 {
		t.Fatalf("FailoverRate = %d/%d, want 1/3", failedOver, total)
	}

	src, err := db.ProxyLog.TopFailoverSources(since, 5)
	if err != nil {
		t.Fatalf("TopFailoverSources: %v", err)
	}
	if len(src) != 1 || src[0].ChannelID != 1 || src[0].Failed != 1 {
		t.Fatalf("TopFailoverSources = %+v, want ch1 x1", src)
	}
}

// TestListFilterHonorsPageSizeOfThousand: the console offers a 1000-row page,
// so the store must not silently clamp it back to 500.
func TestListFilterHonorsPageSizeOfThousand(t *testing.T) {
	db := openTestDB(t)
	for i := 0; i < 650; i++ {
		if _, err := db.ProxyLog.Insert(&domain.ProxyLog{
			RequestID: fmt.Sprintf("req-%d", i), ChannelID: 1, Model: "gpt-4o", Status: 200, Attempt: 1,
		}); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
	rows, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 1000})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 650 {
		t.Fatalf("rows = %d, want 650 (limit 1000 must not clamp to 500)", len(rows))
	}
}

// TestPromoteAttemptRepointsSurvivingRow: when the proxy hands back an earlier
// request-shaped 4xx instead of a trailing 5xx, PromoteAttempt makes that
// earlier row the surviving one and folds the rest under it.
func TestPromoteAttemptRepointsSurvivingRow(t *testing.T) {
	db := openTestDB(t)
	requestID := "req-promote-001"
	first := &domain.ProxyLog{
		RequestID: requestID, ChannelID: 11, Model: "gpt-4o", Status: 400,
		ErrorBrief: "invalid_request", Attempt: 1,
	}
	recordAttempt(t, db, first)
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: requestID, ChannelID: 12, Model: "gpt-4o", Status: 503, Attempt: 2,
	})
	recordAttempt(t, db, &domain.ProxyLog{
		RequestID: requestID, ChannelID: 13, Model: "gpt-4o", Status: 503, Attempt: 3,
	})

	// A row from another request must be ignored.
	if err := db.ProxyLog.PromoteAttempt(requestID, 999999); err != nil {
		t.Fatalf("promote bogus: %v", err)
	}
	if err := db.ProxyLog.PromoteAttempt("", first.ID); err != nil {
		t.Fatalf("promote empty request: %v", err)
	}
	if err := db.ProxyLog.PromoteAttempt(requestID, first.ID); err != nil {
		t.Fatalf("promote: %v", err)
	}
	rows, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 50})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}
	row := rows[0]
	if row.ID != first.ID || row.Status != 400 {
		t.Fatalf("surviving row = id %d status %d, want id %d status 400", row.ID, row.Status, first.ID)
	}
	if len(row.Attempts) != 3 {
		t.Fatalf("attempts = %d, want 3", len(row.Attempts))
	}
	if !row.Attempts[0].Final || row.Attempts[1].Final || row.Attempts[2].Final {
		t.Fatalf("final flags = %v/%v/%v, want only first", row.Attempts[0].Final, row.Attempts[1].Final, row.Attempts[2].Final)
	}
}
