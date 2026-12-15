package httpapi_test

import (
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func adminPostV416(t *testing.T, url, body string) (int, []byte) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer admin-secret")
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, raw
}

func TestUsageEstimateBackfillAndSummaryEndpoints(t *testing.T) {
	base, _, db := setupServerWithConfig(t, "http://127.0.0.1:1", nil)
	quote := domain.PriceQuoteSnapshot{
		Model: "deepseek-v4.1-flash", ScopeKey: "catalog:deepseek-v4.1-flash", Source: "catalog", Purpose: "reference",
		Status: "calculable", Unit: domain.QuoteUnit{Kind: "iso", Code: "USD"},
		Values:    domain.QuoteValues{Mode: "token", Input: float64PtrInline(2), Output: float64PtrInline(8)},
		ExpiresAt: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano),
	}
	if _, err := db.SavePriceQuote(quote); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ProxyLog.Insert(&domain.ProxyLog{
		RequestID: "bf-http-1", Model: "大肥鱼", UpstreamModel: "deepseek-v4.1-flash-fuli", Status: 200,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO usage_records
		(request_id, model, path, prompt_tokens, completion_tokens, total_tokens, status, billing_status)
		VALUES ('bf-http-1', '大肥鱼', 'chat/completions', 2000, 1000, 3000, 200, 'unpriced')`); err != nil {
		t.Fatal(err)
	}

	status, raw := adminPostV416(t, base+"/admin/usage/estimate-backfill?days=7", "")
	if status != http.StatusOK {
		t.Fatalf("backfill status=%d raw=%s", status, raw)
	}
	var backfill struct {
		Days          int     `json:"days"`
		Scanned       int     `json:"scanned"`
		Matched       int     `json:"matched"`
		Unmatched     int     `json:"unmatched"`
		EstimatedCost float64 `json:"estimated_cost"`
	}
	if err := json.Unmarshal(raw, &backfill); err != nil {
		t.Fatalf("decode backfill: %v raw=%s", err, raw)
	}
	if backfill.Days != 7 || backfill.Matched != 1 || backfill.EstimatedCost <= 0 {
		t.Fatalf("backfill response = %+v", backfill)
	}

	status, raw = adminGetV415(t, base+"/admin/usage/billing-summary?days=7")
	if status != http.StatusOK {
		t.Fatalf("summary status=%d raw=%s", status, raw)
	}
	var summary struct {
		Days int `json:"days"`
		Rows []struct {
			BillingStatus string  `json:"billing_status"`
			Records       int     `json:"records"`
			Cost          float64 `json:"cost"`
		} `json:"rows"`
	}
	if err := json.Unmarshal(raw, &summary); err != nil {
		t.Fatalf("decode summary: %v raw=%s", err, raw)
	}
	if summary.Days != 7 || len(summary.Rows) != 1 {
		t.Fatalf("summary response = %+v", summary)
	}
	row := summary.Rows[0]
	if row.BillingStatus != "estimated" || row.Records != 1 || row.Cost <= 0 {
		t.Fatalf("summary row = %+v", row)
	}

	// Idempotent: a second run finds nothing left to price.
	status, raw = adminPostV416(t, base+"/admin/usage/estimate-backfill?days=7", "")
	if status != http.StatusOK {
		t.Fatalf("second backfill status=%d raw=%s", status, raw)
	}
	if err := json.Unmarshal(raw, &backfill); err != nil {
		t.Fatalf("decode second backfill: %v raw=%s", err, raw)
	}
	if backfill.Matched != 0 {
		t.Fatalf("second backfill matched=%d, want 0", backfill.Matched)
	}
}
