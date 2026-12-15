package store

import (
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func TestUnmatchedCatalogModelsGroupsByUpstream(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	rows := []domain.ProxyLog{
		{RequestID: "u-1", Model: "大肥鱼", UpstreamModel: "mystery-upstream-xyz", Status: 200},
		{RequestID: "u-2", Model: "alma", UpstreamModel: "mystery-upstream-xyz", Status: 200},
		{RequestID: "u-3", Model: "plain-model", Status: 200},
	}
	for i := range rows {
		if _, err := db.ProxyLog.Insert(&rows[i]); err != nil {
			t.Fatalf("insert log: %v", err)
		}
	}
	items, err := db.UnmatchedCatalogModels(7, 10)
	if err != nil {
		t.Fatalf("unmatched: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("items = %+v, want 2 grouped rows", items)
	}
	byModel := map[string]CatalogUnmatchedModel{}
	for _, item := range items {
		byModel[item.Model] = item
	}
	up, ok := byModel["mystery-upstream-xyz"]
	if !ok {
		t.Fatalf("missing upstream model group: %+v", items)
	}
	if up.Requests != 2 {
		t.Fatalf("upstream requests = %d, want 2", up.Requests)
	}
	gotAliases := strings.Join(up.RequestedModels, ",")
	if !strings.Contains(gotAliases, "大肥鱼") || !strings.Contains(gotAliases, "alma") {
		t.Fatalf("requested_models = %v, want aliases 大肥鱼 and alma", up.RequestedModels)
	}
	plain, ok := byModel["plain-model"]
	if !ok || plain.Requests != 1 || len(plain.RequestedModels) != 1 || plain.RequestedModels[0] != "plain-model" {
		t.Fatalf("plain group = %+v", plain)
	}
}

func TestBackfillCatalogEstimates(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	saveReferenceQuote(t, db, "deepseek-v4.1-flash")

	// One row whose upstream model is a variant of the catalog model, one row
	// with no matching quote at all.
	if _, err := db.ProxyLog.Insert(&domain.ProxyLog{
		RequestID: "bf-1", Model: "大肥鱼", UpstreamModel: "deepseek-v4.1-flash-fuli", Status: 200,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO usage_records
		(request_id, model, path, prompt_tokens, completion_tokens, total_tokens, status, billing_status)
		VALUES ('bf-1', '大肥鱼', 'chat/completions', 1000, 500, 1500, 200, 'unpriced')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO usage_records
		(request_id, model, path, prompt_tokens, completion_tokens, total_tokens, status, billing_status)
		VALUES ('bf-2', 'unknown-model-zzz', 'chat/completions', 100, 50, 150, 200, 'unpriced')`); err != nil {
		t.Fatal(err)
	}

	res, err := db.BackfillCatalogEstimates(7)
	if err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if res.Scanned != 2 || res.Matched != 1 || res.Unmatched != 1 || res.Skipped != 0 {
		t.Fatalf("result = %+v, want scanned=2 matched=1 unmatched=1", res)
	}
	if res.EstimatedCost <= 0 {
		t.Fatalf("estimated cost = %v, want > 0", res.EstimatedCost)
	}
	if len(res.UnmatchedTop) != 1 || res.UnmatchedTop[0].Model != "unknown-model-zzz" {
		t.Fatalf("unmatched_top = %+v", res.UnmatchedTop)
	}

	var status, evidence string
	var cost float64
	if err := db.QueryRow(`SELECT billing_status, cost, billing_evidence FROM usage_records WHERE request_id = 'bf-1'`).Scan(&status, &cost, &evidence); err != nil {
		t.Fatal(err)
	}
	if status != "estimated" || cost <= 0 {
		t.Fatalf("bf-1 status=%s cost=%v, want estimated with positive cost", status, cost)
	}
	for _, want := range []string{`"backfill":true`, `"estimate_source":"catalog_reference"`, `"reference_model":"deepseek-v4.1-flash"`, `"requested_model":"大肥鱼"`, `"upstream_model":"deepseek-v4.1-flash-fuli"`} {
		if !strings.Contains(evidence, want) {
			t.Fatalf("evidence missing %s: %s", want, evidence)
		}
	}
	if err := db.QueryRow(`SELECT billing_status FROM usage_records WHERE request_id = 'bf-2'`).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "unpriced" {
		t.Fatalf("bf-2 status = %s, want unpriced (unchanged)", status)
	}

	// Second run is a no-op: estimated rows are left alone.
	res, err = db.BackfillCatalogEstimates(7)
	if err != nil {
		t.Fatalf("second backfill: %v", err)
	}
	if res.Scanned != 1 || res.Matched != 0 || res.Unmatched != 1 {
		t.Fatalf("second result = %+v, want scanned=1 matched=0 unmatched=1", res)
	}

	summary, err := db.UsageBillingSummary(7)
	if err != nil {
		t.Fatalf("summary: %v", err)
	}
	byStatus := map[string]UsageBillingSummaryRow{}
	for _, row := range summary {
		byStatus[row.BillingStatus] = row
	}
	if byStatus["estimated"].Records != 1 || byStatus["estimated"].Cost <= 0 {
		t.Fatalf("summary estimated = %+v", byStatus["estimated"])
	}
	if byStatus["unpriced"].Records != 1 {
		t.Fatalf("summary unpriced = %+v", byStatus["unpriced"])
	}
}

func TestSweepStalePendingOutcomes(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	stale := &domain.ProxyLog{RequestID: "stale-pending", Model: "m", Status: 200, Stream: true}
	fresh := &domain.ProxyLog{RequestID: "fresh-pending", Model: "m", Status: 200, Stream: true}
	for _, row := range []*domain.ProxyLog{stale, fresh} {
		if _, err := db.ProxyLog.Insert(row); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`UPDATE proxy_logs SET created_at = ? WHERE request_id = 'stale-pending'`,
		time.Now().UTC().Add(-time.Hour).Format("2006-01-02 15:04:05")); err != nil {
		t.Fatal(err)
	}

	swept, err := db.ProxyLog.SweepStalePendingOutcomes(15 * time.Minute)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if swept != 1 {
		t.Fatalf("swept = %d, want 1", swept)
	}
	outcome := func(requestID string) string {
		var v string
		if err := db.QueryRow(`SELECT completion_outcome FROM proxy_logs WHERE request_id = ?`, requestID).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	if got := outcome("stale-pending"); got != "canceled" {
		t.Fatalf("stale outcome = %s, want canceled", got)
	}
	if got := outcome("fresh-pending"); got != "pending" {
		t.Fatalf("fresh outcome = %s, want pending", got)
	}
}

func TestProxyLogCoalescedFilter(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	rows := []*domain.ProxyLog{
		{RequestID: "co-1", Model: "m", Status: 200, Coalesced: true},
		{RequestID: "hit-1", Model: "m", Status: 200, CacheHit: true},
		{RequestID: "plain-1", Model: "m", Status: 200},
	}
	for _, row := range rows {
		if _, err := db.ProxyLog.Insert(row); err != nil {
			t.Fatal(err)
		}
	}
	got, err := db.ProxyLog.ListFilter(ProxyLogFilter{CoalescedOnly: true, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].RequestID != "co-1" || !got[0].Coalesced || got[0].CacheHit {
		t.Fatalf("coalesced filter = %+v", got)
	}
	hits, err := db.ProxyLog.ListFilter(ProxyLogFilter{CacheHitOnly: true, Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].RequestID != "hit-1" || !hits[0].CacheHit || hits[0].Coalesced {
		t.Fatalf("cache_hit filter = %+v", hits)
	}
}
