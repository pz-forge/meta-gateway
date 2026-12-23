package httpapi_test

import (
	"net/http"
	"strings"
	"testing"
)

// An empty admin list used to marshal a nil Go slice as JSON null:
// GET /admin/proxy-logs?q=nomatch and /admin/keepalive/events on an empty
// table returned the bare body `null`. The console's getList() tolerates it,
// but any `.[]`-style API consumer fails on null, so empty lists must be [].
func TestEmptyAdminListsReturnJSONArray(t *testing.T) {
	base, _, _ := setupServerWithConfig(t, "http://127.0.0.1:1", nil)
	for _, endpoint := range []string{
		"/admin/proxy-logs?limit=5",
		"/admin/proxy-logs?limit=5&q=zzzznotfound",
		"/admin/keepalive/events?limit=5",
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
