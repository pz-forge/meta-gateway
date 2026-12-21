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

// A 524 (gateway timeout, observed at a fixed ~125s origin window) speaks for
// the whole channel: every sibling variant sits behind the same origin and
// would burn the same window again. Production saw one request pay 4×524 on
// the same channel (~8 minutes) before the walk reached a channel that
// answered in seconds. The failover walk must retire the channel after the
// first gateway timeout instead of walking its siblings.
func TestGatewayTimeoutRetiresChannelAndSkipsSiblings(t *testing.T) {
	// setupProxy grants a same-key retry budget (2 attempts); a 524 does not
	// heal on a key retry, so the first candidate burns both attempts before
	// the walk decides anything.
	upstream := &queuedRelay{results: []*relay.Result{
		response(524, `upstream timeout`),
		response(524, `upstream timeout`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMemberID, _ := setupProxy(t, upstream)
	high, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	// A sibling variant of the same channel on the same route (a different
	// group, as the route_member unique key is route+channel+group): the
	// pre-fix walk would have picked this sibling next and paid a third 125s
	// window against the same origin.
	sibling, err := db.RouteMember.Create(&domain.RouteMember{RouteID: high.RouteID, ChannelID: high.ChannelID, GroupName: "alt", Priority: 19, Weight: 100, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-524-channel",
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
		t.Fatalf("calls = %v, want [high high low]: the timed-out channel's sibling must not be retried", upstream.calls)
	}

	sib, err := db.RouteMember.GetByID(sibling)
	if err != nil {
		t.Fatal(err)
	}
	if sib.CooldownUntil != nil {
		t.Fatalf("sibling was cooled down by the channel's gateway timeout: %v", sib.CooldownUntil)
	}
}

// Production runs the exhausted candidate walk (exhaust_channel_failover_enabled=1):
// a gateway timeout there must also retire the whole channel instead of being
// forced back into the prefer-channel sibling walk.
func TestExhaustWalkGatewayTimeoutRetiresChannel(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusGatewayTimeout, `gateway timeout`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMemberID, _ := setupProxy(t, upstream)
	high, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	routeID := high.RouteID
	channelID := high.ChannelID
	if _, err := db.RouteMember.Create(&domain.RouteMember{RouteID: routeID, ChannelID: channelID, GroupName: "alt", Priority: 19, Weight: 100, Enabled: true}); err != nil {
		t.Fatal(err)
	}
	service.SetRetryPolicy(0, time.Minute)
	service.SetCrossChannelFailoverEnabled(true)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-exhaust-504",
		Model:     "model",
		Body:      []byte(`{"model":"model"}`),
	})
	if result.Body != nil {
		result.Body.Close()
	}
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(upstream.calls) != 2 || upstream.calls[0] != exHighURL || upstream.calls[1] != exLowURL {
		t.Fatalf("gateway timeout must retire the whole channel in the exhausted walk: %#v", upstream.calls)
	}
}
