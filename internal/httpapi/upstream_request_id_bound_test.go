package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/store"
)

// The upstream's X-Request-Id is stored on every attempt (proxy_logs) and
// echoed back to the client inside copyResponseHeaders. Go's HTTP client
// accepts response headers up to ~10 MiB, so an upstream could otherwise fill
// attempt rows and client responses with megabytes of arbitrary bytes.
func TestOversizedUpstreamRequestIDIsBounded(t *testing.T) {
	longID := strings.Repeat("U", 4096)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", longID)
		_, _ = w.Write([]byte(`{"id":"u1","object":"chat.completion","model":"gpt-test","choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	defer upstream.Close()
	base, token, db := setupServer(t, upstream.URL)

	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-test","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d want 200", resp.StatusCode)
	}

	want := longID[:requestIDLimitForTest]
	if got := resp.Header.Get("X-Request-Id"); got != want {
		t.Fatalf("client echo len=%d want %d", len(got), len(want))
	}
	logs, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Model: "gpt-test", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) == 0 {
		t.Fatal("expected a proxy log row")
	}
	if len(logs[0].UpstreamRequestID) > requestIDLimitForTest {
		t.Fatalf("unbounded upstream_request_id stored: len=%d", len(logs[0].UpstreamRequestID))
	}
	if logs[0].UpstreamRequestID != want {
		t.Fatalf("upstream_request_id=%q want clipped %d-byte prefix", logs[0].UpstreamRequestID, len(want))
	}
}

// A non-ASCII or control-laden upstream id is dropped rather than stored or
// echoed back to clients.
func TestMalformedUpstreamRequestIDIsDropped(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", "上游-123")
		_, _ = w.Write([]byte(`{"id":"u2","object":"chat.completion","model":"gpt-test","choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	defer upstream.Close()
	base, token, db := setupServer(t, upstream.URL)

	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-test","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d want 200", resp.StatusCode)
	}
	if got := resp.Header.Get("X-Request-Id"); got != "" {
		t.Fatalf("malformed upstream id was echoed back: %q", got)
	}
	logs, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Model: "gpt-test", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) == 0 {
		t.Fatal("expected a proxy log row")
	}
	if logs[0].UpstreamRequestID != "" {
		t.Fatalf("malformed upstream id was stored: %q", logs[0].UpstreamRequestID)
	}
}
