package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

func sentMaxTokens(t *testing.T, body []byte) int {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatalf("upstream body is not JSON: %v (%s)", err, body)
	}
	raw, ok := payload["max_tokens"]
	if !ok {
		t.Fatalf("upstream body lost max_tokens: %s", body)
	}
	value, ok := raw.(float64)
	if !ok {
		t.Fatalf("max_tokens is not a number: %T (%s)", raw, body)
	}
	return int(value)
}

// A ceiling learned from an upstream 400 is persisted to model_capabilities,
// but the in-memory map that drives pre-send clamping starts empty in every
// new process. Before hydration, a deploy forgot the ceiling and the next
// 1,048,576-token request paid another 400 + a walk over 7 attempts.
// Production evidence: deepseek-v4.1-flash was learned as 393216 on
// 2026-12-21T11:38Z and the host was restarted dozens of times afterwards.
func TestLearnedMaxOutputTokensSurvivesRestart(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highID, lowID := setupProxy(t, upstream)
	exConfigureMembers(t, db, highID, lowID, 50, 30, "deepseek-v4.1-flash", "deepseek-v4.1-flash")
	service.learnMaxOutputTokens("deepseek-v4.1-flash", "deepseek-v4.1-flash", 393216)

	row, err := db.ModelCapability.Get("deepseek-v4.1-flash")
	if err != nil || row == nil {
		t.Fatalf("learned capability not persisted: row=%v err=%v", row, err)
	}
	if row.MaxOutputTokens != 393216 || domain.NormalizeCapabilitySource(row.Source) != domain.CapabilitySourceLearned {
		t.Fatalf("persisted row = %+v, want learned 393216", row)
	}

	// Simulate a restart: the new process has no in-memory ceilings yet.
	service.paramMu.Lock()
	service.maxOutputTokens = map[string]int{}
	service.paramMu.Unlock()

	result, _ := service.ForwardWithMeta(context.Background(), Request{
		RequestID: "hydrate-learned", Model: "model",
		Body: []byte(`{"model":"model","max_tokens":1048576}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	if result.Body != nil {
		_ = result.Body.Close()
	}
	if len(upstream.bodies) != 1 {
		t.Fatalf("upstream calls = %d, want 1", len(upstream.bodies))
	}
	if got := sentMaxTokens(t, upstream.bodies[0]); got != 393216 {
		t.Fatalf("max_tokens sent = %d, want 393216 (hydrated learned ceiling)", got)
	}
}

// An operator setting max_output_tokens by hand should also clamp, instead of
// only showing a number in the capability table while forwards ignore it.
func TestManualMaxOutputTokensClamps(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highID, lowID := setupProxy(t, upstream)
	exConfigureMembers(t, db, highID, lowID, 50, 30, "manual-clamp", "manual-clamp")
	if err := db.ModelCapability.Upsert(&domain.Capability{
		Model: "manual-clamp", Source: domain.CapabilitySourceManual, MaxOutputTokens: 8192,
	}); err != nil {
		t.Fatalf("upsert capability: %v", err)
	}

	result, _ := service.ForwardWithMeta(context.Background(), Request{
		RequestID: "hydrate-manual", Model: "model",
		Body: []byte(`{"model":"model","max_tokens":65536}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	if result.Body != nil {
		_ = result.Body.Close()
	}
	if len(upstream.bodies) != 1 {
		t.Fatalf("upstream calls = %d, want 1", len(upstream.bodies))
	}
	if got := sentMaxTokens(t, upstream.bodies[0]); got != 8192 {
		t.Fatalf("max_tokens sent = %d, want 8192 (manual ceiling)", got)
	}
}

// Catalog limits are third-party metadata, not an agreement with this
// upstream, so they stay informational and must not silently truncate.
func TestCatalogMaxOutputTokensNotClamped(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highID, lowID := setupProxy(t, upstream)
	exConfigureMembers(t, db, highID, lowID, 50, 30, "catalog-clamp", "catalog-clamp")
	if err := db.ModelCapability.Upsert(&domain.Capability{
		Model: "catalog-clamp", Source: domain.CapabilitySourceCatalog, MaxOutputTokens: 8192,
	}); err != nil {
		t.Fatalf("upsert capability: %v", err)
	}

	result, _ := service.ForwardWithMeta(context.Background(), Request{
		RequestID: "hydrate-catalog", Model: "model",
		Body: []byte(`{"model":"model","max_tokens":65536}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	if result.Body != nil {
		_ = result.Body.Close()
	}
	if len(upstream.bodies) != 1 {
		t.Fatalf("upstream calls = %d, want 1", len(upstream.bodies))
	}
	if got := sentMaxTokens(t, upstream.bodies[0]); got != 65536 {
		t.Fatalf("max_tokens sent = %d, want 65536 (catalog must not clamp)", got)
	}
}
