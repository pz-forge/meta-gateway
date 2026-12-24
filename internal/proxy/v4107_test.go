package proxy

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

// A 429 whose message states the upstream's own request-count window
// ("您已达到请求数限制：1分钟内最多请求10次") is the shared key being throttled,
// not one model failing. The whole channel must cool and the failover walk
// must not burn its sibling variants into the same 429: one request must not
// keep buying throttled attempts on the same upstream account.
func TestRateLimitHintCoolsWholeChannelAndSkipsSiblings(t *testing.T) {
	limited := `{"error":{"message":"您已达到请求数限制：1分钟内最多请求10次 (request id: 202612211412441234567890abcdef)"}}`
	// setupProxy grants a same-key retry budget (2 attempts); a 429 does not
	// heal on a key retry, so the first candidate burns both attempts before
	// the walk decides anything.
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusTooManyRequests, limited),
		response(http.StatusTooManyRequests, limited),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMemberID, lowMemberID := setupProxy(t, upstream)
	// Auto-disable tally only increments when a threshold is configured; the
	// point of this test is that a rate-limit 429 never feeds it.
	service.SetAutoDisableThreshold(5)
	high, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	// A sibling variant of the same channel on the same route (a different
	// group, as the route_member unique key is route+channel+group), ranked
	// above the fallback channel: cooling only the hit member would send the
	// failover walk straight into this sibling's 429, since it shares the
	// same throttled upstream key.
	sibling, err := db.RouteMember.Create(&domain.RouteMember{RouteID: high.RouteID, ChannelID: high.ChannelID, GroupName: "alt", Priority: 19, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	otherRouteID, err := db.Route.Create(&domain.Route{ModelPattern: "other-model", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	otherMember, err := db.RouteMember.Create(&domain.RouteMember{RouteID: otherRouteID, ChannelID: high.ChannelID, Priority: 10, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-429-window",
		Model:     "model",
		Body:      []byte(`{"model":"model","messages":[{"role":"user","content":"hi"}]}`),
	})
	if result.Body != nil {
		result.Body.Close()
	}
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(upstream.calls) != 3 || !strings.Contains(upstream.calls[2], "low.example") {
		t.Fatalf("calls = %v, want [high high low]: the throttled channel's sibling must not be retried", upstream.calls)
	}

	fixedNow := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	wantUntil := fixedNow.Add(time.Minute)
	for name, id := range map[string]int64{"hit": highMemberID, "sibling": sibling, "other route": otherMember} {
		m, err := db.RouteMember.GetByID(id)
		if err != nil {
			t.Fatal(err)
		}
		if m.CooldownUntil == nil {
			t.Fatalf("%s member was not cooled down", name)
		}
		if !m.CooldownUntil.Equal(wantUntil) {
			t.Fatalf("%s cooldown = %v, want %v", name, m.CooldownUntil, wantUntil)
		}
		if m.LastError != "upstream_status_429" {
			t.Fatalf("%s last_error = %q, want upstream_status_429", name, m.LastError)
		}
	}
	low, err := db.RouteMember.GetByID(lowMemberID)
	if err != nil {
		t.Fatal(err)
	}
	if low.CooldownUntil != nil {
		t.Fatalf("fallback member should not be cooled, got %v", low.CooldownUntil)
	}
	// A client burst hitting the upstream's own RPM limit is not a broken
	// channel: it must not feed the consecutive-failure tally toward
	// auto-disable.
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

// A plain 429 with no rate-limit window in its body keeps the old
// member-scoped reading: only the hit member cools and the channel tally
// still counts it.
func TestRateLimitWithoutHintStaysMemberScoped(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusTooManyRequests, `{"error":{"message":"Too Many Requests"}}`),
		response(http.StatusTooManyRequests, `{"error":{"message":"Too Many Requests"}}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMemberID, _ := setupProxy(t, upstream)
	service.SetAutoDisableThreshold(5)
	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-429-no-hint",
		Model:     "model",
		Body:      []byte(`{"model":"model"}`),
	})
	if result.Body != nil {
		result.Body.Close()
	}
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(upstream.calls) != 3 || !strings.Contains(upstream.calls[2], "low.example") {
		t.Fatalf("calls = %v, want [high high low]", upstream.calls)
	}
	high, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	wantUntil := time.Date(2026, 7, 14, 0, 1, 0, 0, time.UTC)
	if high.CooldownUntil == nil || !high.CooldownUntil.Equal(wantUntil) {
		t.Fatalf("hit member cooldown = %v, want %v (plain 429 keeps member-scoped cooldown)", high.CooldownUntil, wantUntil)
	}
	ch, err := db.Channel.GetByID(high.ChannelID)
	if err != nil {
		t.Fatal(err)
	}
	if ch.ConsecutiveFailures != 1 {
		t.Fatalf("consecutive_failures = %d, want 1 (plain 429 still counts)", ch.ConsecutiveFailures)
	}
}

// A digit-free capacity-saturation 429 (production channel 38:
// model_capacity_exceeded "The upstream capacity for the current group is
// saturated"; new-api: "当前分组上游负载已饱和，请稍后再试") names the shared
// upstream group, not one model variant. Even though retryHintFromText finds
// no wait window, the whole channel must cool and the sibling variant must not
// be burned into the same saturated group.
func TestCapacitySaturationCoolsWholeChannelAndSkipsSiblings(t *testing.T) {
	payloads := map[string]string{
		"upstream capacity": `{"error":{"code":"model_capacity_exceeded","message":"The upstream capacity for the current group is saturated. Please try again later."}}`,
		"new-api api_limit": `{"error":{"code":"api_limit","type":"system_error","message":"当前分组上游负载已饱和，请稍后再试 (request id: 202612211412441234567890abcdef)"}}`,
	}
	for name, limited := range payloads {
		t.Run(name, func(t *testing.T) {
			upstream := &queuedRelay{results: []*relay.Result{
				response(http.StatusTooManyRequests, limited),
				response(http.StatusTooManyRequests, limited),
				response(http.StatusOK, `{"ok":true}`),
			}}
			service, db, highMemberID, lowMemberID := setupProxy(t, upstream)
			service.SetAutoDisableThreshold(5)
			high, err := db.RouteMember.GetByID(highMemberID)
			if err != nil {
				t.Fatal(err)
			}
			sibling, err := db.RouteMember.Create(&domain.RouteMember{RouteID: high.RouteID, ChannelID: high.ChannelID, GroupName: "alt", Priority: 19, Weight: 100, Enabled: true})
			if err != nil {
				t.Fatal(err)
			}
			result := service.ChatCompletions(context.Background(), Request{
				RequestID: "req-429-saturated",
				Model:     "model",
				Body:      []byte(`{"model":"model","messages":[{"role":"user","content":"hi"}]}`),
			})
			if result.Body != nil {
				result.Body.Close()
			}
			if result.Err != nil || result.StatusCode != http.StatusOK {
				t.Fatalf("unexpected result: %+v", result)
			}
			if len(upstream.calls) != 3 || !strings.Contains(upstream.calls[2], "low.example") {
				t.Fatalf("calls = %v, want [high high low]: the saturated channel's sibling must not be retried", upstream.calls)
			}
			fixedNow := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
			wantUntil := fixedNow.Add(time.Minute)
			for memberName, id := range map[string]int64{"hit": highMemberID, "sibling": sibling} {
				m, err := db.RouteMember.GetByID(id)
				if err != nil {
					t.Fatal(err)
				}
				if m.CooldownUntil == nil || !m.CooldownUntil.Equal(wantUntil) {
					t.Fatalf("%s cooldown = %v, want %v", memberName, m.CooldownUntil, wantUntil)
				}
				if m.LastError != "upstream_status_429" {
					t.Fatalf("%s last_error = %q, want upstream_status_429", memberName, m.LastError)
				}
			}
			low, err := db.RouteMember.GetByID(lowMemberID)
			if err != nil {
				t.Fatal(err)
			}
			if low.CooldownUntil != nil {
				t.Fatalf("fallback member should not be cooled, got %v", low.CooldownUntil)
			}
			ch, err := db.Channel.GetByID(high.ChannelID)
			if err != nil {
				t.Fatal(err)
			}
			if ch.ConsecutiveFailures != 0 {
				t.Fatalf("consecutive_failures = %d, want 0 (capacity saturation is not a broken channel)", ch.ConsecutiveFailures)
			}
			if ch.Status != domain.StatusEnabled {
				t.Fatalf("channel status = %q, want enabled", ch.Status)
			}
		})
	}
}
