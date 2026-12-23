package proxy

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
)

// A candidate the gateway never contacts (model-blocked variant, or a channel a
// prompt guard excludes) must not consume the retry budget. Production showed a
// request burning 6 of its 10 attempts on skipped variants before succeeding on
// the last allowed one; one more skip would have turned a healthy route into a
// 503. These two tests pin that behaviour with retryTimes=0 so a single wasted
// attempt is immediately visible.

func TestModelBlockedSkipKeepsRetryBudget(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highMemberID, _ := setupProxy(t, upstream)
	service.SetRetryPolicy(0, time.Minute)

	member, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.BlockModel(member.ChannelID, "model", "model_not_found"); err != nil {
		t.Fatal(err)
	}

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-model-block-skip-budget",
		Model:     "model",
		Body:      []byte(`{"model":"model","messages":[{"role":"user","content":"hi"}]}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("model-blocked skip consumed the retry budget: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.bodies) != 1 {
		t.Fatalf("upstream calls = %d, want 1", len(upstream.bodies))
	}
}

func TestGuardExcludedChannelSkipKeepsRetryBudget(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, `{"ok":true}`)}}
	service, db, highMemberID, _ := setupProxy(t, upstream)
	service.SetRetryPolicy(0, time.Minute)

	member, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	rule := &store.PromptGuardRule{
		Name:         "skip-high-channel",
		Pattern:      `FORBIDDEN_MARKER`,
		Action:       "exclude",
		ChannelScope: member.ChannelID,
		Enabled:      true,
	}
	if err := db.PromptGuard.Upsert(rule); err != nil {
		t.Fatal(err)
	}

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-guard-exclude-skip-budget",
		Model:     "model",
		Body:      []byte(`{"model":"model","messages":[{"role":"user","content":"FORBIDDEN_MARKER"}]}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("guard-excluded skip consumed the retry budget: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.bodies) != 1 {
		t.Fatalf("upstream calls = %d, want 1", len(upstream.bodies))
	}
}
