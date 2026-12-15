package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
)

// modelAwareRelay answers by the model picked out of the forwarded body, so a
// fallback replay is visible: the body's model has been rewritten while the
// upstream URL is whatever member won selection.
type modelAwareRelay struct {
	mu     sync.Mutex
	models []string
	fail   map[string]int
}

func (r *modelAwareRelay) answer(body []byte) *relay.Result {
	var payload struct {
		Model string `json:"model"`
	}
	_ = json.Unmarshal(body, &payload)
	r.mu.Lock()
	r.models = append(r.models, payload.Model)
	status := r.fail[payload.Model]
	r.mu.Unlock()
	if status == 0 {
		return response(http.StatusOK, `{"id":"ok","model":"`+payload.Model+`"}`)
	}
	return response(status, `{"error":"upstream"}`)
}

func (r *modelAwareRelay) ChatCompletionsContext(_ context.Context, _, _ string, body []byte, _ bool) *relay.Result {
	return r.answer(body)
}

func (r *modelAwareRelay) ForwardContext(_ context.Context, _, _, _ string, body []byte) *relay.Result {
	return r.answer(body)
}

func (r *modelAwareRelay) ForwardWithHeaders(_ context.Context, _, _ string, _ http.Header, body []byte) *relay.Result {
	return r.answer(body)
}

func (r *modelAwareRelay) seen() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.models...)
}

// setupFallbackProxy wires route "model" with fallback ["backup"], and a
// "backup" route served by the low channel. It returns the backup member so a
// team access test can name it explicitly.
func setupFallbackProxy(t *testing.T, upstream Relay, reverse bool) (*Service, *store.DB, int64, int64, int64) {
	t.Helper()
	service, db, highMember, lowMember := setupProxy(t, upstream)
	primary, err := db.Route.GetByModel("model")
	if err != nil {
		t.Fatal(err)
	}
	primary.FallbackModels = `["backup"]`
	if reverse {
		primary.FallbackModels = `["backup","missing"]`
	}
	if err := db.Route.Update(primary); err != nil {
		t.Fatal(err)
	}
	channels, err := db.Channel.List()
	if err != nil || len(channels) == 0 {
		t.Fatalf("channels: %v", err)
	}
	backupRouteID, err := db.Route.Create(&domain.Route{ModelPattern: "backup", Enabled: true,
		FallbackModels: func() string {
			if reverse {
				return `["model"]`
			}
			return ""
		}()})
	if err != nil {
		t.Fatal(err)
	}
	backupMember, err := db.RouteMember.Create(&domain.RouteMember{RouteID: backupRouteID, ChannelID: channels[0].ID, Priority: 10, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	return service, db, highMember, lowMember, backupMember
}

func TestModelFallbackReplaysAgainstFallbackModel(t *testing.T) {
	upstream := &modelAwareRelay{fail: map[string]int{"model": http.StatusServiceUnavailable}}
	service, _, _, _, _ := setupFallbackProxy(t, upstream, false)
	result, meta := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(`{"model":"model","messages":[]}`)})
	if result.StatusCode != http.StatusOK {
		t.Fatalf("fallback status=%d body=%s", result.StatusCode, readResultBody(result))
	}
	if meta == nil || meta.FallbackFrom != "model" || meta.ResolvedModel != "backup" {
		t.Fatalf("fallback meta=%+v", meta)
	}
	seen := upstream.seen()
	if len(seen) < 2 || seen[0] != "model" || seen[len(seen)-1] != "backup" {
		t.Fatalf("upstream models=%v", seen)
	}
}

func TestModelFallbackSkippedWhenFallbackModelNotAuthorized(t *testing.T) {
	upstream := &modelAwareRelay{fail: map[string]int{"model": http.StatusServiceUnavailable}}
	service, _, high, _, backup := setupFallbackProxy(t, upstream, false)
	_, meta := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(`{"model":"model","messages":[]}`),
		TeamAccess: &domain.TeamAccess{UserID: 1, Models: []string{"model"}, MemberIDs: map[int64]bool{high: true, backup: true}}})
	for _, model := range upstream.seen() {
		if model == "backup" {
			t.Fatalf("unauthorized fallback forwarded: %v", upstream.seen())
		}
	}
	if meta != nil && meta.FallbackFrom != "" {
		t.Fatalf("unauthorized fallback meta=%+v", meta)
	}
}

func TestModelFallbackSkippedWhenTeamDisablesFailover(t *testing.T) {
	upstream := &modelAwareRelay{fail: map[string]int{"model": http.StatusServiceUnavailable}}
	service, _, high, _, backup := setupFallbackProxy(t, upstream, false)
	_, _ = service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(`{"model":"model","messages":[]}`),
		TeamAccess: &domain.TeamAccess{UserID: 1, Models: []string{"model", "backup"}, MemberIDs: map[int64]bool{high: true, backup: true}, DisableFailover: true}})
	for _, model := range upstream.seen() {
		if model == "backup" {
			t.Fatalf("disabled failover still fell back: %v", upstream.seen())
		}
	}
}

func TestModelFallbackChainDoesNotLoop(t *testing.T) {
	upstream := &modelAwareRelay{fail: map[string]int{"model": http.StatusServiceUnavailable, "backup": http.StatusServiceUnavailable}}
	service, _, _, _, _ := setupFallbackProxy(t, upstream, true)
	result, _ := service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(`{"model":"model","messages":[]}`)})
	if result.StatusCode == http.StatusOK {
		t.Fatalf("all-failing chain unexpectedly succeeded")
	}
	seen := upstream.seen()
	if len(seen) > 10 {
		t.Fatalf("fallback loop: %d upstream calls: %v", len(seen), seen)
	}
	var modelSeen, backupSeen bool
	for _, m := range seen {
		if m == "model" {
			modelSeen = true
		}
		if m == "backup" {
			backupSeen = true
		}
	}
	if !modelSeen || !backupSeen {
		t.Fatalf("expected both primary and fallback attempts, got %v", seen)
	}
}

func TestAllowsFallbackModelReappliesKeyLists(t *testing.T) {
	cases := []struct {
		name    string
		allowed []string
		denied  []string
		model   string
		want    bool
	}{
		{name: "no restriction", model: "alma", want: true},
		{name: "empty model never allowed", model: "  ", want: false},
		{name: "allowlist hit", allowed: []string{"alma"}, model: "alma", want: true},
		{name: "allowlist miss", allowed: []string{"alma"}, model: "other", want: false},
		{name: "denylist wins over allowlist", allowed: []string{"alma"}, denied: []string{"alma"}, model: "alma", want: false},
		{name: "denylist alone", denied: []string{"alma"}, model: "alma", want: false},
		{name: "denylist other model", denied: []string{"alma"}, model: "other", want: true},
		// Matching is exact on purpose: a wildcard here would be looser than the
		// HTTP layer's check and would widen a restricted key.
		{name: "wildcard is not a pattern", allowed: []string{"*"}, model: "alma", want: false},
		{name: "prefix is not a pattern", allowed: []string{"al*"}, model: "alma", want: false},
		{name: "entries are trimmed", allowed: []string{" alma "}, model: "alma", want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := Request{AllowedModels: tc.allowed, DeniedModels: tc.denied}
			if got := req.allowsFallbackModel(tc.model); got != tc.want {
				t.Fatalf("allowsFallbackModel(%q)=%v want %v", tc.model, got, tc.want)
			}
		})
	}
}

func TestModelFallbackRespectsKeyAllowlist(t *testing.T) {
	upstream := &modelAwareRelay{fail: map[string]int{"model": http.StatusServiceUnavailable}}
	service, _, _, _, _ := setupFallbackProxy(t, upstream, false)
	_, _ = service.ForwardWithMeta(context.Background(), Request{Model: "model", Body: []byte(`{"model":"model","messages":[]}`),
		AllowedModels: []string{"model"}})
	for _, model := range upstream.seen() {
		if model == "backup" {
			t.Fatalf("key allowlist bypassed by fallback: %v", upstream.seen())
		}
	}
}

func TestParseFallbackModels(t *testing.T) {
	cases := []struct {
		raw  string
		want []string
	}{
		{raw: "", want: nil},
		{raw: `["a"," b ","","a"]`, want: []string{"a", "b"}},
		{raw: `a, b ,,a`, want: nil},
		{raw: `["x", 3]`, want: nil},
		{raw: `not json [`, want: nil},
	}
	for _, tc := range cases {
		got := parseFallbackModels(tc.raw)
		if strings.Join(got, ",") != strings.Join(tc.want, ",") {
			t.Errorf("parseFallbackModels(%q)=%v want %v", tc.raw, got, tc.want)
		}
	}
}

func readResultBody(result *relay.Result) string {
	if result == nil || result.Body == nil {
		return ""
	}
	body, _ := io.ReadAll(result.Body)
	return string(body)
}
