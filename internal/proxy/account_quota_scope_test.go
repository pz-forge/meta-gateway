package proxy

import (
	"context"
	"net/http"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

// Production: channel 12 held $0.010318 and refused a $0.113270 request. The
// old code read that as an account-wide verdict and cooled every route member
// of the site for 30m, hiding the cheaper variants the remaining balance could
// easily afford — and a probe of the expensive model repeated the freeze every
// half hour, so the site effectively never came back for real traffic.
//
// A shortfall is priced per request, so only the (channel, model) row that could
// not afford its request is retired; the request still fails over, and the
// sibling rows keep serving.
func TestQuotaShortfallRetiresOnlyTheFailingMember(t *testing.T) {
	shortfall := `{"error":{"code":"insufficient_user_quota","message":"预扣费额度失败, 用户剩余额度: $0.010318, 需要预扣费额度: $0.113270"}}`
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusForbidden, shortfall),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)
	high, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}
	sibling, err := db.RouteMember.Create(&domain.RouteMember{RouteID: high.RouteID, ChannelID: high.ChannelID, GroupName: "alt", Priority: 5, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	otherRoute, err := db.Route.Create(&domain.Route{ModelPattern: "other-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	otherMember, err := db.RouteMember.Create(&domain.RouteMember{RouteID: otherRoute, ChannelID: high.ChannelID, Priority: 10, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-quota-shortfall-scope",
		Model:     "model",
		Body:      []byte(`{"model":"model"}`),
	})
	if result.Body != nil {
		result.Body.Close()
	}
	// The client must still get the answer: one expensive row being out of
	// reach says nothing about the rest of the pool.
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}

	hit, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}
	if hit.CooldownUntil == nil {
		t.Fatal("the row that could not afford its request should be cooled")
	}
	if hit.LastError != "account_error" {
		t.Fatalf("hit last_error = %q, want account_error", hit.LastError)
	}

	for name, id := range map[string]int64{"sibling": sibling, "other route": otherMember} {
		m, err := db.RouteMember.GetByID(id)
		if err != nil {
			t.Fatal(err)
		}
		if m.CooldownUntil != nil {
			t.Fatalf("%s member was cooled to %v by another model's shortfall", name, m.CooldownUntil)
		}
	}

	// The healthy fallback channel answered the request and stays untouched.
	low, err := db.RouteMember.GetByID(lowMember)
	if err != nil {
		t.Fatal(err)
	}
	if low.CooldownUntil != nil {
		t.Fatalf("low member should not be cooled, got %v", low.CooldownUntil)
	}
	// A shortfall must not accumulate toward auto-disable of the channel: the
	// balance can be topped up at any time.
	ch, err := db.Channel.GetByID(high.ChannelID)
	if err != nil {
		t.Fatal(err)
	}
	if ch.ConsecutiveFailures != 0 {
		t.Fatalf("consecutive_failures = %d, want 0", ch.ConsecutiveFailures)
	}
	if ch.Status != domain.StatusEnabled {
		t.Fatalf("channel status = %q, want enabled", ch.Status)
	}
}
