package httpapi_test

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/store"
)

func TestAlertEventsRuleFilter(t *testing.T) {
	base, _, db := setupServerWithConfig(t, "http://127.0.0.1:1", nil)
	now := time.Now().UTC()
	for _, ev := range []*store.AlertEvent{
		{RuleID: 3, RuleName: "fail rate", Metric: "request_fail_rate", Operator: "gt", Value: 0.42, Threshold: 0.2, Level: "warning", Message: "too many failures", FiredAt: now, Delivered: true},
		{RuleID: 5, RuleName: "model changes", Metric: "model_change_removed", Operator: "gt", Value: 21, Threshold: 0, Level: "warning", Message: "21 pending", FiredAt: now, Delivered: false},
	} {
		if err := db.InsertAlertEvent(ev); err != nil {
			t.Fatal(err)
		}
	}
	status, raw := adminGetV415(t, base+"/admin/alert-rules/events?limit=10&rule_id=3")
	if status != http.StatusOK {
		t.Fatalf("status=%d raw=%s", status, raw)
	}
	var resp struct {
		Items []store.AlertEvent `json:"items"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode: %v raw=%s", err, raw)
	}
	if len(resp.Items) != 1 || resp.Items[0].RuleID != 3 || resp.Items[0].Message != "too many failures" {
		t.Fatalf("filtered items = %+v", resp.Items)
	}
	_, raw = adminGetV415(t, base+"/admin/alert-rules/events?limit=10")
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("decode unfiltered: %v raw=%s", err, raw)
	}
	if len(resp.Items) != 2 {
		t.Fatalf("unfiltered items = %d, want 2", len(resp.Items))
	}
}
