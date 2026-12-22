package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/store"
)

// usage_records only stores the HTTP status, so a 200 stream that broke after
// the first byte (completion_outcome='failed' in proxy_logs) used to count as
// a success in the dashboard summary and never appeared in the failed series,
// while the logs page already labels it failed. With the outcome mirrored onto
// the metered row, summary, series and top models agree with the logs page.
func TestUsageCountsFailedDeliveryUnderServerErrors(t *testing.T) {
	db := openTestDB(t)
	now := time.Now().UTC().Truncate(time.Minute)
	at := now.Add(-10 * time.Minute)
	since := now.Add(-time.Hour)

	seedUsage(t, db, "ok", "gpt-a", 100, 200, 0.1, at)
	seedUsage(t, db, "client", "gpt-a", 100, 400, 0, at)
	seedUsage(t, db, "server", "gpt-a", 100, 502, 0, at)
	seedUsage(t, db, "redirect", "gpt-a", 100, 302, 0, at)
	broken := seedUsage(t, db, "broken-200", "gpt-b", 100, 200, 0.2, at)
	if _, err := db.Exec(`UPDATE usage_records SET completion_outcome = 'failed' WHERE id = ?`, broken); err != nil {
		t.Fatal(err)
	}
	// A client-canceled 200 stream is not a failure: the logs page keeps it out
	// of the failed bucket and so must the usage aggregates.
	canceled := seedUsage(t, db, "canceled-200", "gpt-b", 50, 200, 0.05, at)
	if _, err := db.Exec(`UPDATE usage_records SET completion_outcome = 'canceled' WHERE id = ?`, canceled); err != nil {
		t.Fatal(err)
	}

	summary, err := db.Usage.SummaryRange(store.UsageScope{}, &since, nil)
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	if summary.RequestCount != 6 || summary.OkCount != 2 || summary.ClientErrorCount != 1 ||
		summary.ServerErrorCount != 2 || summary.OtherCount != 1 {
		t.Fatalf("summary breakdown = %+v, want 6 total: 2 ok / 1 4xx / 2 5xx (incl. broken 200) / 1 other", summary)
	}

	series, err := db.Usage.Series(store.UsageScope{}, now.Add(-2*time.Hour), now.Add(time.Hour), 3)
	if err != nil {
		t.Fatalf("series: %v", err)
	}
	var failed, total int
	for i := range series.Failed {
		failed += series.Failed[i]
		total += series.Requests[i]
	}
	if total != 6 || failed != 3 {
		t.Fatalf("series totals = %d requests / %d failed, want 6/3 (400, 502 and the broken 200)", total, failed)
	}

	top, err := db.Usage.TopModels(store.UsageScope{}, &since, nil, 8)
	if err != nil {
		t.Fatalf("top models: %v", err)
	}
	for _, row := range top {
		if row.Model == "gpt-b" && row.Requests != 2 {
			t.Fatalf("gpt-b requests = %d, want 2", row.Requests)
		}
		if row.Model == "gpt-b" && row.Failed != 1 {
			t.Fatalf("gpt-b failed = %d, want 1 (the broken 200 only; canceled stays out)", row.Failed)
		}
		if row.Model == "gpt-a" && row.Failed != 2 {
			t.Fatalf("gpt-a failed = %d, want 2 (400 + 502)", row.Failed)
		}
	}
}
