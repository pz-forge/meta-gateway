package httpapi_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

// An empty admin list used to marshal a nil Go slice as JSON null:
// GET /admin/proxy-logs?q=nomatch, /admin/keepalive/events, /admin/usage and
// /admin/checkin/logs on an empty table returned the bare body `null`. The
// console's getList() tolerates it, but any `.[]`-style API consumer fails on
// null, so empty lists must be [].
func TestEmptyAdminListsReturnJSONArray(t *testing.T) {
	base, _, _ := setupServerWithConfig(t, "http://127.0.0.1:1", nil)
	for _, endpoint := range []string{
		"/admin/proxy-logs?limit=5",
		"/admin/proxy-logs?limit=5&q=zzzznotfound",
		"/admin/keepalive/events?limit=5",
		"/admin/usage?limit=5",
		"/admin/checkin/logs?limit=5",
		"/admin/probes",
		"/admin/model-health",
	} {
		status, raw := adminGetV415(t, base+endpoint)
		if status != http.StatusOK {
			t.Fatalf("%s: status=%d want 200 raw=%s", endpoint, status, string(raw))
		}
		if got := strings.TrimSpace(string(raw)); got != "[]" {
			t.Errorf("%s: body=%q want []", endpoint, got)
		}
	}
}

// /admin/models/unify/batches wraps two lists in an object; both fields used to
// be null on a fresh install.
func TestEmptyUnifyBatchesListsReturnJSONArray(t *testing.T) {
	base, _, _ := setupServerWithConfig(t, "http://127.0.0.1:1", nil)
	status, raw := adminGetV415(t, base+"/admin/models/unify/batches")
	if status != http.StatusOK {
		t.Fatalf("status=%d want 200 raw=%s", status, string(raw))
	}
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("invalid json: %v raw=%s", err, string(raw))
	}
	for _, key := range []string{"batches", "deleted"} {
		if got := strings.TrimSpace(string(payload[key])); got != "[]" {
			t.Errorf("%s=%q want []", key, got)
		}
	}
}
