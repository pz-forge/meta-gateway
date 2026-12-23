package httpapi_test

import (
	"net/http"
	"testing"
)

// TestAdminListLimitsAreBounded covers the three admin list endpoints that
// only rejected non-positive limits: on production, ?limit=99999999 returned
// every row (sessions 71KB/0.43s, alert events 139KB) while the other list
// endpoints already enforce 1..500. Out-of-range limits must now be a 400 and
// the console defaults (50) must keep working.
func TestAdminListLimitsAreBounded(t *testing.T) {
	base, _, _ := setupServerWithConfig(t, "http://127.0.0.1:1", nil)

	endpoints := []string{
		"/admin/sessions",
		"/admin/alert-rules/events",
		"/admin/keepalive/events",
	}
	for _, ep := range endpoints {
		for _, bad := range []string{"0", "-1", "99999999", "abc"} {
			status, raw := adminGetV415(t, base+ep+"?limit="+bad)
			if status != http.StatusBadRequest {
				t.Fatalf("%s?limit=%s: status=%d want 400 raw=%s", ep, bad, status, raw)
			}
		}
		for _, good := range []string{"", "?limit=50", "?limit=1", "?limit=500"} {
			status, raw := adminGetV415(t, base+ep+good)
			if status != http.StatusOK {
				t.Fatalf("%s%s: status=%d want 200 raw=%s", ep, good, status, raw)
			}
		}
	}
}
