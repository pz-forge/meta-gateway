package httpapi_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/config"
	"github.com/lan/meta-gateway/internal/crypto"
	"github.com/lan/meta-gateway/internal/httpapi"
	"github.com/lan/meta-gateway/internal/store"
)

func TestOperationsEndpointsAndAdminAudit(t *testing.T) {
	dataDir := t.TempDir()
	db, err := store.OpenTest(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	enc, err := crypto.New("operations-test-master-key-at-least-32-characters")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{AdminToken: "admin-test", AdminTokens: []string{"admin-test"}, MetricsToken: "metrics-test", BackupDir: filepath.Join(dataDir, "backups"), MaxAdminBodyBytes: 1024, AuditRetentionDays: 90, AuditRetentionRows: 100000, ExchangeAllowSecretExport: true}
	server := httptest.NewServer(httpapi.NewTestRouter(t, cfg, db, enc))
	defer server.Close()

	assertStatus(t, http.MethodGet, server.URL+"/healthz", "", nil, http.StatusOK)
	assertStatus(t, http.MethodGet, server.URL+"/readyz", "", nil, http.StatusOK)
	for _, probe := range []string{"/healthz", "/readyz"} {
		if body := assertStatus(t, http.MethodHead, server.URL+probe, "", nil, http.StatusOK); len(body) != 0 {
			t.Fatalf("HEAD %s body=%q", probe, body)
		}
	}
	// HEAD falls through to the matching GET handler on every GET route
	// (monitors probe "/" with HEAD), while per-route auth still applies.
	for _, tc := range []struct {
		path     string
		token    string
		status   int
		location string
	}{
		{"/", "", http.StatusTemporaryRedirect, "/console"},
		{"/console/", "", http.StatusTemporaryRedirect, "/console"},
		{"/admin-ui", "", http.StatusPermanentRedirect, "/console"},
		{"/landing", "", http.StatusOK, ""},
		{"/metrics", "", http.StatusUnauthorized, ""},
		{"/metrics", "metrics-test", http.StatusOK, ""},
	} {
		req, err := http.NewRequest(http.MethodHead, server.URL+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if tc.token != "" {
			req.Header.Set("Authorization", "Bearer "+tc.token)
		}
		// Never follow redirects: the redirect itself is what is asserted.
		client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.status || len(body) != 0 {
			t.Fatalf("HEAD %s token=%q status=%d body=%q", tc.path, tc.token, resp.StatusCode, body)
		}
		if tc.location != "" && resp.Header.Get("Location") != tc.location {
			t.Fatalf("HEAD %s Location=%q", tc.path, resp.Header.Get("Location"))
		}
	}
	adminShell := assertStatus(t, http.MethodGet, server.URL+"/console/", "", nil, http.StatusOK)
	if !bytes.Contains(adminShell, []byte(`<div id="root"></div>`)) {
		t.Fatalf("admin shell=%s", adminShell)
	}
	assertStatus(t, http.MethodGet, server.URL+"/console/routing", "", nil, http.StatusOK)
	assertStatus(t, http.MethodGet, server.URL+"/console/assets/missing.js", "", nil, http.StatusNotFound)
	assertStatus(t, http.MethodGet, server.URL+"/metrics", "", nil, http.StatusUnauthorized)
	metrics := assertStatus(t, http.MethodGet, server.URL+"/metrics", "metrics-test", nil, http.StatusOK)
	if !strings.Contains(string(metrics), "meta_gateway_ready 1") {
		t.Fatalf("metrics=%s", metrics)
	}

	assertStatus(t, http.MethodGet, server.URL+"/admin/sites", "wrong", nil, http.StatusUnauthorized)
	site := []byte(`{"name":"audited","base_url":"https://example.com","platform":"openai-compatible","status":"enabled"}`)
	assertStatus(t, http.MethodPost, server.URL+"/admin/sites", "admin-test", site, http.StatusCreated)
	// HEAD on an admin read route is served like GET and, like GET, is not an
	// audit event; auth is still required.
	assertStatus(t, http.MethodHead, server.URL+"/admin/sites", "", nil, http.StatusUnauthorized)
	if body := assertStatus(t, http.MethodHead, server.URL+"/admin/sites", "admin-test", nil, http.StatusOK); len(body) != 0 {
		t.Fatalf("HEAD /admin/sites body=%q", body)
	}
	auditRaw := assertStatus(t, http.MethodGet, server.URL+"/admin/audit-events?limit=20", "admin-test", nil, http.StatusOK)
	var events []store.AuditEvent
	if err := json.Unmarshal(auditRaw, &events); err != nil {
		t.Fatal(err)
	}
	var foundSuccess, foundAuth bool
	for _, event := range events {
		if event.Action == "admin.site.create" && event.Outcome == "success" && event.StatusCode == http.StatusCreated {
			foundSuccess = true
		}
		if event.Action == "admin.auth" && event.Category == "unauthorized" {
			foundAuth = true
		}
		if event.Action == "admin.site.request" {
			t.Fatalf("HEAD admin read should not be audited: %+v", event)
		}
	}
	if !foundSuccess || !foundAuth {
		t.Fatalf("events=%+v", events)
	}

	backupRaw := assertStatus(t, http.MethodPost, server.URL+"/admin/backups", "admin-test", []byte(`{"path":"ignored"}`), http.StatusCreated)
	var backupRecord store.BackupRecord
	if err := json.Unmarshal(backupRaw, &backupRecord); err != nil {
		t.Fatal(err)
	}
	if backupRecord.Status != "success" || !strings.HasPrefix(backupRecord.Name, "meta-gateway-") {
		t.Fatalf("backup=%+v", backupRecord)
	}
	listRaw := assertStatus(t, http.MethodGet, server.URL+"/admin/backups", "admin-test", nil, http.StatusOK)
	if !bytes.Contains(listRaw, []byte(backupRecord.Name)) || bytes.Contains(listRaw, []byte("ignored")) {
		t.Fatalf("backups=%s", listRaw)
	}
}

func TestAdminBodyLimitAndTrailingJSON(t *testing.T) {
	dataDir := t.TempDir()
	db, err := store.OpenTest(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	enc, _ := crypto.New("body-limit-test-master-key-at-least-32-characters")
	cfg := &config.Config{AdminToken: "admin", AdminTokens: []string{"admin"}, MetricsToken: "metrics", BackupDir: filepath.Join(dataDir, "backups"), MaxAdminBodyBytes: 64, ExchangeAllowSecretExport: true}
	server := httptest.NewServer(httpapi.NewTestRouter(t, cfg, db, enc))
	defer server.Close()
	assertStatus(t, http.MethodPost, server.URL+"/admin/sites", "admin", []byte(`{"name":"one"}{"name":"two"}`), http.StatusBadRequest)
	oversized := []byte(`{"name":"` + strings.Repeat("a", 128) + `"}`)
	body := assertStatus(t, http.MethodPost, server.URL+"/admin/sites", "admin", oversized, http.StatusBadRequest)
	if bytes.Contains(bytes.ToLower(body), []byte("request body too large")) {
		t.Fatalf("leaked decoder detail: %s", body)
	}
	// Runtime settings must use the same contextual admin body limit; this
	// endpoint previously decoded r.Body directly and could bypass it.
	runtimeBody := []byte(`{"retry_times":1,"padding":"` + strings.Repeat("x", 128) + `"}`)
	assertStatus(t, http.MethodPut, server.URL+"/admin/runtime-settings", "admin", runtimeBody, http.StatusBadRequest)
}

func assertStatus(t *testing.T, method, url, token string, body []byte, status int) []byte {
	t.Helper()
	request, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	raw, _ := io.ReadAll(response.Body)
	if response.StatusCode != status {
		t.Fatalf("%s %s status=%d want=%d body=%s", method, url, response.StatusCode, status, raw)
	}
	return raw
}
