package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func TestListSessionsAggregatesUsageAndAttempts(t *testing.T) {
	db := openTestDB(t)
	now := time.Now().UTC()
	for i, row := range []*domain.ProxyLog{
		{RequestID: "req-s1", ChannelID: 11, Model: "gpt-4o", Status: 200, SessionKey: "thread-1", LatencyMs: 100},
		{RequestID: "req-s2", ChannelID: 12, Model: "claude-sonnet", Status: 200, SessionKey: "thread-1", LatencyMs: 200},
		{RequestID: "req-s3", ChannelID: 12, Model: "claude-sonnet", Status: 502, SessionKey: "thread-2", LatencyMs: 50},
		{RequestID: "req-s4", ChannelID: 12, Model: "no-session", Status: 200, LatencyMs: 50},
	} {
		if _, err := db.ProxyLog.Insert(row); err != nil {
			t.Fatalf("insert log %d: %v", i, err)
		}
	}
	usages := []*domain.UsageRecord{
		{RequestID: "req-s1", ChannelID: 11, Model: "gpt-4o", PromptTokens: 100, CompletionTokens: 20, TotalTokens: 120, Cost: 0.01, Status: 200, CreatedAt: now},
		{RequestID: "req-s2", ChannelID: 12, Model: "claude-sonnet", PromptTokens: 50, CompletionTokens: 10, TotalTokens: 60, CacheReadTokens: 40, Cost: 0.02, Status: 200, CreatedAt: now},
	}
	for _, u := range usages {
		if _, err := db.Usage.Insert(u); err != nil {
			t.Fatalf("insert usage: %v", err)
		}
	}
	items, total, err := db.ProxyLog.ListSessions(store.SessionFilter{})
	if err != nil {
		t.Fatalf("list sessions: %v", err)
	}
	if total != 2 || len(items) != 2 {
		t.Fatalf("total=%d len=%d, want 2 sessions", total, len(items))
	}
	var s1, s2 *store.SessionSummary
	for i := range items {
		switch items[i].SessionKey {
		case "thread-1":
			s1 = &items[i]
		case "thread-2":
			s2 = &items[i]
		}
	}
	if s1 == nil || s2 == nil {
		t.Fatalf("missing sessions: %+v", items)
	}
	if s1.RequestCount != 2 || s1.ErrorCount != 0 {
		t.Fatalf("thread-1 counts = %+v", s1)
	}
	if s1.PromptTokens != 150 || s1.CompletionTokens != 30 || s1.TotalTokens != 180 || s1.CacheReadTokens != 40 {
		t.Fatalf("thread-1 tokens = %+v", s1)
	}
	if s1.Cost < 0.029 || s1.Cost > 0.031 {
		t.Fatalf("thread-1 cost = %v", s1.Cost)
	}
	if len(s1.ChannelIDs) != 2 || len(s1.Models) != 2 {
		t.Fatalf("thread-1 breakdown = channels=%v models=%v", s1.ChannelIDs, s1.Models)
	}
	if s2.RequestCount != 1 || s2.ErrorCount != 1 {
		t.Fatalf("thread-2 counts = %+v", s2)
	}

	filtered, total, err := db.ProxyLog.ListSessions(store.SessionFilter{Query: "thread-2"})
	if err != nil || total != 1 || len(filtered) != 1 || filtered[0].SessionKey != "thread-2" {
		t.Fatalf("query filter: total=%d items=%v err=%v", total, filtered, err)
	}
}

// The page is aggregated in two steps (sessions first, then usage for the
// page keys); this covers pagination, deterministic ordering and failover
// deduplication so the split cannot silently drift from the old CTE query.
func TestListSessionsPageUsageOrderingAndFailoverDedup(t *testing.T) {
	db := openTestDB(t)
	base := time.Now().UTC().Add(-time.Hour)
	for _, row := range []*domain.ProxyLog{
		{RequestID: "req-a1", ChannelID: 6, Model: "z-model", Status: 502, SessionKey: "s-old", CreatedAt: base},
		{RequestID: "req-a1", ChannelID: 5, Model: "a-model", Status: 200, SessionKey: "s-old", CreatedAt: base.Add(time.Second)},
		{RequestID: "req-b1", ChannelID: 7, Model: "b-model", Status: 200, SessionKey: "s-new", CreatedAt: base.Add(2 * time.Second)},
	} {
		if _, err := db.ProxyLog.Insert(row); err != nil {
			t.Fatal(err)
		}
	}
	for _, u := range []*domain.UsageRecord{
		{RequestID: "req-a1", PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15, Cost: 0.10, CreatedAt: base},
		{RequestID: "req-b1", PromptTokens: 20, CompletionTokens: 7, TotalTokens: 27, Cost: 0.20, CreatedAt: base},
	} {
		if _, err := db.Usage.Insert(u); err != nil {
			t.Fatal(err)
		}
	}

	page1, total, err := db.ProxyLog.ListSessions(store.SessionFilter{Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	if total != 2 || len(page1) != 1 || page1[0].SessionKey != "s-new" {
		t.Fatalf("page1 total=%d items=%+v", total, page1)
	}
	if page1[0].PromptTokens != 20 || page1[0].TotalTokens != 27 || page1[0].CompletionTokens != 7 {
		t.Fatalf("page1 usage must come from its own session: %+v", page1[0])
	}

	page2, _, err := db.ProxyLog.ListSessions(store.SessionFilter{Limit: 1, Offset: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(page2) != 1 || page2[0].SessionKey != "s-old" {
		t.Fatalf("page2 items=%+v", page2)
	}
	s := page2[0]
	if s.RequestCount != 1 || s.ErrorCount != 1 {
		t.Fatalf("failover attempts must count as one request: %+v", s)
	}
	if s.PromptTokens != 10 || s.TotalTokens != 15 {
		t.Fatalf("failover usage must not double count: %+v", s)
	}
	if len(s.ChannelIDs) != 2 || s.ChannelIDs[0] != 5 || s.ChannelIDs[1] != 6 {
		t.Fatalf("channel ids not sorted/deduped: %v", s.ChannelIDs)
	}
	if len(s.Models) != 2 || s.Models[0] != "a-model" || s.Models[1] != "z-model" {
		t.Fatalf("models not sorted/deduped: %v", s.Models)
	}
}

func TestProxyLogBodiesInsertGetAndPrune(t *testing.T) {
	db := openTestDB(t)
	id, err := db.ProxyLog.InsertBody(&store.ProxyLogBody{
		LogID: 42, RequestID: "req-body", Path: "/v1/chat/completions", Model: "gpt-4o",
		RequestBody: `{"model":"gpt-4o"}`, ResponseBody: `{"ok":true}`, RequestTruncated: true,
	})
	if err != nil || id == 0 {
		t.Fatalf("insert body: id=%d err=%v", id, err)
	}
	got, err := db.ProxyLog.GetBodyByLogID(42)
	if err != nil || got == nil {
		t.Fatalf("get body: %+v err=%v", got, err)
	}
	if got.RequestBody != `{"model":"gpt-4o"}` || !got.RequestTruncated || got.Model != "gpt-4o" {
		t.Fatalf("body roundtrip mismatch: %+v", got)
	}
	if missing, err := db.ProxyLog.GetBodyByLogID(999); err != nil || missing != nil {
		t.Fatalf("missing body: %+v err=%v", missing, err)
	}
	if deleted, err := db.ProxyLog.DeleteBodiesBefore(time.Now().Add(time.Hour)); err != nil || deleted != 1 {
		t.Fatalf("prune: deleted=%d err=%v", deleted, err)
	}
	if got, _ := db.ProxyLog.GetBodyByLogID(42); got != nil {
		t.Fatalf("body should be pruned: %+v", got)
	}
}
