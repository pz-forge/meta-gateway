package httpapi_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/config"
	"github.com/lan/meta-gateway/internal/crypto"
	"github.com/lan/meta-gateway/internal/httpapi"
	"github.com/lan/meta-gateway/internal/store"
)

// A settings save that omits alert_config_json (or ships it empty) must keep the
// stored alert matrix, and the write itself must be distinguishable in the audit
// trail from an admin account change.
func TestRuntimeSettingsSavePreservesAlertConfigAndIsAudited(t *testing.T) {
	dataDir := t.TempDir()
	db, err := store.OpenTest(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	enc, err := crypto.New("runtime-settings-test-master-key-32-chars")
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		AdminToken: "admin-test", AdminTokens: []string{"admin-test"},
		BackupDir: filepath.Join(dataDir, "backups"), MaxAdminBodyBytes: 1 << 20,
		AuditRetentionDays: 90, AuditRetentionRows: 100000,
		RetryTimes:                 2,
		Cooldown:                   30 * time.Second,
		StableFirstDenominator:     25,
		StableFirstPromoteRequests: 100,
		RoutingConcurrencyLimit:    64,
		WebhookThrottleSeconds:     300,
	}
	server := httptest.NewServer(httpapi.NewTestRouter(t, cfg, db, enc))
	defer server.Close()

	readEditable := func() map[string]any {
		t.Helper()
		raw := assertStatus(t, http.MethodGet, server.URL+"/admin/runtime-settings", "admin-test", nil, http.StatusOK)
		var snapshot struct {
			Editable map[string]any `json:"editable"`
		}
		if err := json.Unmarshal(raw, &snapshot); err != nil {
			t.Fatal(err)
		}
		if snapshot.Editable == nil {
			t.Fatalf("no editable in %s", raw)
		}
		return snapshot.Editable
	}

	matrix := `{"telegram":{"enabled":true,"bot_token":"1:abc","chat_id":"7"}}`
	editable := readEditable()
	editable["alert_config_json"] = matrix
	body, err := json.Marshal(editable)
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, http.MethodPut, server.URL+"/admin/runtime-settings", "admin-test", body, http.StatusOK)

	// Same payload with the alert matrix blanked out: the stored one survives.
	editable = readEditable()
	if editable["alert_config_json"] != matrix {
		t.Fatalf("stored matrix not returned: %v", editable["alert_config_json"])
	}
	editable["alert_config_json"] = ""
	body, err = json.Marshal(editable)
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, http.MethodPut, server.URL+"/admin/runtime-settings", "admin-test", body, http.StatusOK)
	editable = readEditable()
	if editable["alert_config_json"] != matrix {
		t.Fatalf("a blank save wiped the alert matrix: %v", editable["alert_config_json"])
	}

	// Explicit "{}" is still honoured, so channels can be turned off on purpose.
	editable["alert_config_json"] = "{}"
	body, err = json.Marshal(editable)
	if err != nil {
		t.Fatal(err)
	}
	assertStatus(t, http.MethodPut, server.URL+"/admin/runtime-settings", "admin-test", body, http.StatusOK)
	if got := readEditable()["alert_config_json"]; got != "{}" {
		t.Fatalf("explicit {} ignored: %v", got)
	}

	auditRaw := assertStatus(t, http.MethodGet, server.URL+"/admin/audit-events?limit=50", "admin-test", nil, http.StatusOK)
	var events []store.AuditEvent
	if err := json.Unmarshal(auditRaw, &events); err != nil {
		t.Fatal(err)
	}
	var settingsWrites int
	for _, event := range events {
		if event.Action == "admin.settings.update" && event.Outcome == "success" {
			settingsWrites++
		}
		if event.Action == "admin.admin.update" {
			t.Fatalf("settings write mislabelled as an admin account change: %+v", event)
		}
	}
	if settingsWrites != 3 {
		t.Fatalf("settings writes recorded=%d events=%+v", settingsWrites, events)
	}
}
