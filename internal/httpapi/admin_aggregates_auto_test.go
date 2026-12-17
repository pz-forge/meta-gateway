package httpapi_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/config"
	"github.com/lan/meta-gateway/internal/crypto"
	"github.com/lan/meta-gateway/internal/httpapi"
	"github.com/lan/meta-gateway/internal/store"
)

// TestAggregateAutoPatternAPI covers the auto_pattern field over the admin API:
// regexp validation, immediate apply from the current discovery snapshot, and
// the update path (clear / keep / invalid).
func TestAggregateAutoPatternAPI(t *testing.T) {
	dataDir := t.TempDir()
	db, _ := store.OpenTest(dataDir)
	defer db.Close()
	enc, _ := crypto.New("aggregate-test-master-key-32-char!")
	cfg := &config.Config{AdminToken: "admin-test", MetricsToken: "metrics-test", BackupDir: filepath.Join(dataDir, "backups"), MaxAdminBodyBytes: 1 << 20, AuditRetentionDays: 90, AuditRetentionRows: 100000, ExchangeAllowSecretExport: true, OutboundAllowCIDRs: []string{"127.0.0.1/32"}, Cooldown: time.Second}
	server := httptest.NewServer(httpapi.NewTestRouter(t, cfg, db, enc))
	defer server.Close()

	var site struct{ ID int64 }
	json.Unmarshal(post(t, server.URL+"/admin/sites", map[string]any{"name": "s", "base_url": "https://api.example.com", "platform": "openai-compatible", "status": "enabled"}), &site)
	var cred struct{ ID int64 }
	json.Unmarshal(post(t, server.URL+"/admin/sites/"+itoa(site.ID)+"/credentials", map[string]any{"kind": "api_key", "secret": "sk-test", "status": "enabled"}), &cred)
	var channel struct{ ID int64 }
	json.Unmarshal(post(t, server.URL+"/admin/channels", map[string]any{"site_id": site.ID, "credential_id": cred.ID, "name": "gy", "base_url": "https://api.example.com", "type_hint": "openai-compatible", "status": "enabled", "model_sync_mode": "auto", "models_csv": "mistral/deepseek-v4-1-flash-1017,glm-5.3"}), &channel)

	// The discovery snapshot is what create/update backfill from.
	if _, err := db.DiscoveredModel.Reconcile(context.Background(), store.ReconcileInput{
		ChannelID: channel.ID,
		Models:    []string{"mistral/deepseek-v4-1-flash-1017", "glm-5.3"},
		Source:    "new-api",
		CheckedAt: time.Now(),
	}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	// An uncompilable regexp is refused before anything is created.
	if code := postExpectStatus(t, server.URL+"/admin/model-aggregates", map[string]any{
		"name":         "bad-pattern",
		"auto_pattern": "(",
		"members":      []map[string]any{},
	}); code != 400 {
		t.Fatalf("invalid auto_pattern create status = %d, want 400", code)
	}

	// Creating with a pattern and no picked members immediately collects the
	// family model already in the snapshot.
	pattern := `^(mistral/)?deepseek-v4[-.]1-flash`
	var created struct {
		ID               int64  `json:"id"`
		RouteID          int64  `json:"route_id"`
		AutoPattern      string `json:"auto_pattern"`
		AutoMembersAdded int    `json:"auto_members_added"`
		AutoApplyError   string `json:"auto_apply_error"`
	}
	json.Unmarshal(post(t, server.URL+"/admin/model-aggregates", map[string]any{
		"name":         "dafeiyu",
		"auto_pattern": pattern,
		"members":      []map[string]any{},
	}), &created)
	if created.RouteID == 0 || created.AutoPattern != pattern {
		t.Fatalf("created = %+v", created)
	}
	if created.AutoApplyError != "" || created.AutoMembersAdded != 1 {
		t.Fatalf("created auto = %d, %q; want 1, empty", created.AutoMembersAdded, created.AutoApplyError)
	}

	var members []struct {
		ChannelID   int64  `json:"channel_id"`
		MappingJSON string `json:"mapping_json"`
	}
	json.Unmarshal(get(t, fmt.Sprintf("%s/admin/routes/%d/members", server.URL, created.RouteID)), &members)
	if len(members) != 1 || members[0].ChannelID != channel.ID {
		t.Fatalf("members = %+v", members)
	}
	var mapping struct {
		Real string `json:"real"`
	}
	_ = json.Unmarshal([]byte(members[0].MappingJSON), &mapping)
	if mapping.Real != "mistral/deepseek-v4-1-flash-1017" {
		t.Fatalf("member real name = %q", mapping.Real)
	}

	// Update with an invalid regexp is refused and leaves the stored pattern.
	aggURL := fmt.Sprintf("%s/admin/model-aggregates/%d", server.URL, created.ID)
	if code := putStatus(t, aggURL, map[string]any{"name": "dafeiyu", "auto_pattern": "["}); code != 400 {
		t.Fatalf("invalid auto_pattern update status = %d, want 400", code)
	}
	var list struct {
		Items []struct {
			AutoPattern string `json:"auto_pattern"`
		} `json:"items"`
	}
	json.Unmarshal(get(t, server.URL+"/admin/model-aggregates"), &list)
	if len(list.Items) != 1 || list.Items[0].AutoPattern != pattern {
		t.Fatalf("list after rejected update = %+v", list.Items)
	}

	// Omitting auto_pattern on update keeps it.
	var kept struct {
		AutoPattern string `json:"auto_pattern"`
	}
	json.Unmarshal(putJSON(t, aggURL, map[string]any{"name": "dafeiyu", "note": "n"}), &kept)
	if kept.AutoPattern != pattern {
		t.Fatalf("update without auto_pattern cleared it: %+v", kept)
	}

	// Re-saving the same pattern is idempotent.
	var resaved struct {
		AutoPattern      string `json:"auto_pattern"`
		AutoMembersAdded int    `json:"auto_members_added"`
	}
	json.Unmarshal(putJSON(t, aggURL, map[string]any{"name": "dafeiyu", "auto_pattern": pattern}), &resaved)
	if resaved.AutoPattern != pattern || resaved.AutoMembersAdded != 0 {
		t.Fatalf("re-saved pattern = %+v, want no new members", resaved)
	}

	// A row already in the snapshot (inserted directly, as a writer that skips
	// the reconcile hook would) is backfilled by the next re-save.
	if _, err := db.Exec(
		`INSERT INTO discovered_models (channel_id, model_name, available, source, checked_at) VALUES (?, ?, 1, 'new-api', ?)`,
		channel.ID, "deepseek-v4.1-flash", time.Now().UTC().Format(time.RFC3339),
	); err != nil {
		t.Fatalf("insert snapshot row: %v", err)
	}
	json.Unmarshal(putJSON(t, aggURL, map[string]any{"name": "dafeiyu", "auto_pattern": pattern}), &resaved)
	if resaved.AutoMembersAdded != 1 {
		t.Fatalf("re-save backfill = %+v, want 1 new member", resaved)
	}

	// An empty string turns auto-collect off.
	var cleared struct {
		AutoPattern string `json:"auto_pattern"`
	}
	json.Unmarshal(putJSON(t, aggURL, map[string]any{"name": "dafeiyu", "auto_pattern": ""}), &cleared)
	if cleared.AutoPattern != "" {
		t.Fatalf("cleared auto_pattern = %q", cleared.AutoPattern)
	}
}
