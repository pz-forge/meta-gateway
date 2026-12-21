package httpapi_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestAdminReadMissingParentResourceReturn404 verifies read-only admin
// sub-resources answer 404 when their parent id does not exist, instead of
// returning an empty 200 payload that looks like "exists but has no data".
func TestAdminReadMissingParentResourceReturn404(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"data":[]}`)
	}))
	defer upstream.Close()
	serverURL, _, _ := setupRelay(t, upstream.URL, "openai")

	code, body := adminDo(t, http.MethodGet, serverURL+"/admin/channels/999999/diagnostics", nil)
	if code != http.StatusNotFound || !strings.Contains(string(body), "channel not found") {
		t.Fatalf("GET missing channel diagnostics = %d %s", code, body)
	}
	code, body = adminDo(t, http.MethodGet, serverURL+"/admin/routes/999999/members", nil)
	if code != http.StatusNotFound || !strings.Contains(string(body), "route not found") {
		t.Fatalf("GET missing route members = %d %s", code, body)
	}
	code, body = adminDo(t, http.MethodGet, serverURL+"/admin/models/unify/batches/999999/ops", nil)
	if code != http.StatusNotFound || !strings.Contains(string(body), "unify batch not found") {
		t.Fatalf("GET missing unify batch ops = %d %s", code, body)
	}
	code, body = adminDo(t, http.MethodPost, serverURL+"/admin/models/unify/batches/999999/undo", nil)
	if code != http.StatusNotFound || !strings.Contains(string(body), "unify batch not found") {
		t.Fatalf("POST undo missing unify batch = %d %s", code, body)
	}
	code, body = adminDo(t, http.MethodGet, serverURL+"/admin/proxy-logs/999999/body", nil)
	if code != http.StatusNotFound || !strings.Contains(string(body), "proxy log not found") {
		t.Fatalf("GET missing proxy log body = %d %s", code, body)
	}

	// A real route still lists its (empty) member set with 200.
	code, body = adminDo(t, http.MethodPost, serverURL+"/admin/routes", map[string]any{
		"model_pattern": "read-missing-test-model",
	})
	if code != http.StatusOK && code != http.StatusCreated {
		t.Fatalf("POST route = %d %s", code, body)
	}
	var created struct {
		ID int64 `json:"id"`
	}
	if err := json.Unmarshal(body, &created); err != nil || created.ID == 0 {
		t.Fatalf("created route = %s", body)
	}
	code, body = adminDo(t, http.MethodGet, fmt.Sprintf("%s/admin/routes/%d/members", serverURL, created.ID), nil)
	if code != http.StatusOK {
		t.Fatalf("GET existing route members = %d %s", code, body)
	}
}
