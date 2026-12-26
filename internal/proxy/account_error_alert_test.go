package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/webhook"
)

// alertRecorder captures the webhook payloads the notifier delivers.
type alertRecorder struct {
	mu       sync.Mutex
	payloads []map[string]any
}

func (a *alertRecorder) add(body []byte) {
	var p map[string]any
	if err := json.Unmarshal(body, &p); err != nil {
		return
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.payloads = append(a.payloads, p)
}

func (a *alertRecorder) all() []map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]map[string]any, len(a.payloads))
	copy(out, a.payloads)
	return out
}

// TestAccountErrorAlertsOncePerStreak pins the operator alert for account-level
// failures. Production channel 33 returned 403 insufficient_user_quota four
// times in one day; each hit cools every route member of the channel for 30
// minutes and up, while the channel probe still answers OK and none of the
// alert-rule metrics carries an account_error signal, so nothing surfaced it
// outside proxy_logs. Only the first failure of a streak alerts; a success
// resets the streak so the next fresh outage alerts again.
func TestAccountErrorAlertsOncePerStreak(t *testing.T) {
	// A permanent verdict: alerts belong to the channel-wide path, a priced
	// shortfall only retires the member (see TestQuotaShortfallRetiresOnlyTheFailingMember).
	quota := `{"error":{"code":"user_relay_banned","message":"您已被封禁"}}`

	rec := &alertRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		rec.add(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	// Walk order per request: high member first, then low member. Each
	// request below is laid out explicitly in the queue.
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusForbidden, quota),  // req 1: high -> account error (streak 1)
		response(http.StatusOK, `{"ok":true}`), // req 1: low -> success
		response(http.StatusForbidden, quota),  // req 2: high -> account error (streak 2)
		response(http.StatusOK, `{"ok":true}`), // req 2: low -> success
		response(http.StatusOK, `{"ok":true}`), // req 3: high -> success resets the streak
		response(http.StatusForbidden, quota),  // req 4: high -> account error (streak 1 again)
		response(http.StatusOK, `{"ok":true}`), // req 4: low -> success
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)
	service.SetWebhookNotifier(webhook.New(server.URL, 0))

	send := func(id string) {
		r := service.ChatCompletions(context.Background(), Request{RequestID: id, Model: "model", Body: []byte(`{"model":"model"}`)})
		if r.Body != nil {
			r.Body.Close()
		}
	}
	clearHealth := func() {
		if err := db.RouteMember.ClearHealth(highMember); err != nil {
			t.Fatal(err)
		}
		if err := db.RouteMember.ClearHealth(lowMember); err != nil {
			t.Fatal(err)
		}
	}

	// First account error of a fresh streak: exactly one alert naming the
	// channel and the trigger model.
	send("req-ae-alert-1")
	got := rec.all()
	if len(got) != 1 {
		t.Fatalf("first account error: alerts = %d, want 1", len(got))
	}
	msg, _ := got[0]["message"].(string)
	if !strings.Contains(msg, "账户级错误") {
		t.Fatalf("alert message = %q, want account-level wording", msg)
	}
	if !strings.Contains(msg, "model") {
		t.Fatalf("alert message = %q, want the triggered model", msg)
	}
	if !strings.Contains(msg, "冷却") {
		t.Fatalf("alert message = %q, want the cooldown", msg)
	}

	// A second failure inside the same streak must stay quiet: the operator
	// already knows about this outage.
	clearHealth()
	send("req-ae-alert-2")
	if n := len(rec.all()); n != 1 {
		t.Fatalf("repeat inside streak: alerts = %d, want still 1", n)
	}

	// A successful relay clears the streak, so the next fresh outage alerts
	// again instead of staying silent for the rest of the process lifetime.
	clearHealth()
	send("req-ae-alert-3")
	clearHealth()
	send("req-ae-alert-4")
	if n := len(rec.all()); n != 2 {
		t.Fatalf("fresh streak after success: alerts = %d, want 2", n)
	}
}
