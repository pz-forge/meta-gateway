package httpapi_test

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func TestAlertEventsEndpoint(t *testing.T) {
	base, _, db := setupServerWithConfig(t, "http://127.0.0.1:1", nil)
	ev := &store.AlertEvent{
		RuleID: 3, RuleName: "fail rate", Metric: "request_fail_rate", Operator: "gt",
		Value: 0.42, Threshold: 0.2, Level: "warning", Message: "too many failures",
		FiredAt: time.Now().UTC(), Delivered: true,
	}
	if err := db.InsertAlertEvent(ev); err != nil {
		t.Fatal(err)
	}
	status, raw := adminGetV415(t, base+"/admin/alert-rules/events?limit=5")
	if status != http.StatusOK {
		t.Fatalf("status=%d raw=%s", status, raw)
	}
	var resp struct {
		Items []store.AlertEvent `json:"items"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode: %v raw=%s", err, raw)
	}
	if len(resp.Items) != 1 {
		t.Fatalf("items = %+v, want 1", resp.Items)
	}
	got := resp.Items[0]
	if got.RuleName != "fail rate" || got.Metric != "request_fail_rate" || !got.Delivered || got.Value != 0.42 {
		t.Fatalf("event = %+v", got)
	}
}

func TestRefreshEndpointTriggersUsageBackfill(t *testing.T) {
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
		RequestID: "auto-bf-1", Model: "大肥鱼", UpstreamModel: "deepseek-v4.1-flash-fuli", Status: 200,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO usage_records
		(request_id, model, path, prompt_tokens, completion_tokens, total_tokens, status, billing_status)
		VALUES ('auto-bf-1', '大肥鱼', 'chat/completions', 1000, 500, 1500, 200, 'unpriced')`); err != nil {
		t.Fatal(err)
	}

	status, raw := adminPostV416(t, base+"/admin/discovery/refresh", "")
	if status != http.StatusOK {
		t.Fatalf("refresh status=%d raw=%s", status, raw)
	}
	var billingStatus string
	var cost float64
	if err := db.QueryRow(`SELECT billing_status, cost FROM usage_records WHERE request_id = 'auto-bf-1'`).Scan(&billingStatus, &cost); err != nil {
		t.Fatal(err)
	}
	if billingStatus != "estimated" || cost <= 0 {
		t.Fatalf("usage record status=%s cost=%v, want estimated with cost > 0", billingStatus, cost)
	}
}

func TestRefreshEndpointRequiresAdmin(t *testing.T) {
	base, _, _ := setupServerWithConfig(t, "http://127.0.0.1:1", nil)
	resp, err := http.Post(base+"/admin/discovery/refresh", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status=%d, want 401 without admin token", resp.StatusCode)
	}
}
