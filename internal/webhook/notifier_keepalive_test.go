package webhook

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// TestAlertDeliveryReusesKeepAliveConnection proves that consecutive alert
// deliveries to the same endpoint reuse a single TCP connection. Before the
// drain fix the response body was closed without being read to EOF, so the
// transport could never return the connection to the idle pool and every alert
// (and every retry) opened a fresh connection. Alert storms coincide with
// outages, which is exactly when socket churn is least welcome.
func TestAlertDeliveryReusesKeepAliveConnection(t *testing.T) {
	var newConns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// A small non-empty ack body, like the real providers return.
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	n := New("", 0)
	n.SetAlertConfig(AlertConfig{WebhookURL: srv.URL})

	for i := 0; i < 3; i++ {
		res := n.SendAlertResult(context.Background(), AlertWarning, "channel down", "boom")
		if !res.Delivered {
			t.Fatalf("delivery %d not delivered: %s", i, res.Reason)
		}
	}

	if got := newConns.Load(); got != 1 {
		t.Fatalf("new connections = %d, want 1 (keep-alive should be reused)", got)
	}
}
