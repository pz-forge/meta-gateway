package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func TestReconcilePartialDiscoveryMergesPreviousModels(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	channelID, err := db.Channel.Create(&domain.Channel{Name: "partial-ch", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	now := time.Now().UTC()
	if _, err := db.DiscoveredModel.Reconcile(ctx, store.ReconcileInput{
		ChannelID: channelID, Models: []string{"a", "b", "c"}, CheckedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	full, err := db.DiscoveredModel.List(&channelID)
	if err != nil || len(full) != 3 {
		t.Fatalf("baseline models=%d err=%v", len(full), err)
	}

	// One key failed to list: only "a" came back, but b/c must survive.
	if _, err := db.DiscoveredModel.Reconcile(ctx, store.ReconcileInput{
		ChannelID: channelID, Models: []string{"a"}, CheckedAt: now.Add(time.Minute), PartialDiscovery: true,
	}); err != nil {
		t.Fatal(err)
	}
	after, err := db.DiscoveredModel.List(&channelID)
	if err != nil {
		t.Fatal(err)
	}
	names := make(map[string]bool, len(after))
	for _, m := range after {
		names[m.ModelName] = true
	}
	if !names["a"] || !names["b"] || !names["c"] {
		t.Fatalf("partial discovery dropped models: %+v", names)
	}
	channel, err := db.Channel.GetByID(channelID)
	if err != nil {
		t.Fatal(err)
	}
	if channel.ModelsCSV != "a,b,c" {
		t.Fatalf("models_csv after partial = %q, want a,b,c", channel.ModelsCSV)
	}
	if changes := mustChanges(t, db); changes.Summary.Removed != 0 {
		t.Fatalf("partial discovery raised pending removals: %+v", changes.Summary)
	}

	// A complete snapshot that only sees "a" finally records b and c as gone.
	if _, err := db.DiscoveredModel.Reconcile(ctx, store.ReconcileInput{
		ChannelID: channelID, Models: []string{"a"}, CheckedAt: now.Add(2 * time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	after, err = db.DiscoveredModel.List(&channelID)
	if err != nil || len(after) != 1 || after[0].ModelName != "a" {
		t.Fatalf("complete reconcile after partial: %+v err=%v", after, err)
	}
	if changes := mustChanges(t, db); changes.Summary.Removed != 2 {
		t.Fatalf("complete removal summary=%+v, want 2", changes.Summary)
	}
}

func TestFailRateAndFiltersExcludeClientErrors(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	channelID, err := db.Channel.Create(&domain.Channel{Name: "proxy-ch", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	insert := func(status int, brief string) {
		t.Helper()
		if _, err := db.ProxyLog.Insert(&domain.ProxyLog{
			RequestID: "req-" + brief + "-" + time.Now().Format("150405.000000000"),
			ChannelID: channelID, Status: status, ErrorBrief: brief, Model: "m",
		}); err != nil {
			t.Fatal(err)
		}
	}
	insert(200, "")
	insert(400, "upstream_error: invalid parameter")
	insert(422, "upstream_error: unprocessable")
	insert(500, "upstream_error: boom")

	total, failed := db.ProxyLog.FailRate(now.Add(-time.Hour))
	if total != 4 || failed != 1 {
		t.Fatalf("FailRate = (%d,%d), want (4,1)", total, failed)
	}
	channels, err := db.ProxyLog.TopFailingChannels(now.Add(-time.Hour), 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(channels) != 1 || channels[0].ChannelID != channelID || channels[0].Failed != 1 {
		t.Fatalf("TopFailingChannels = %+v, want only the 500", channels)
	}
	briefs, err := db.ProxyLog.TopFailBriefs(now.Add(-time.Hour), 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(briefs) != 1 || briefs[0].Brief != "upstream_error: boom" {
		t.Fatalf("TopFailBriefs = %+v", briefs)
	}
	logs, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{FailedOnly: true, Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) != 1 || logs[0].Status != 500 {
		t.Fatalf("FailedOnly returned %d rows: %+v", len(logs), logs)
	}
	// Client errors stay visible through the normal log listing.
	all, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Limit: 20})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 4 {
		t.Fatalf("all logs=%d, want 4", len(all))
	}
}
