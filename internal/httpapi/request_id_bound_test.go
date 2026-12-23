package httpapi_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/store"
)

const requestIDLimitForTest = 128

// X-Request-Id from the client used to flow into chi's request context verbatim
// (up to MaxHeaderBytes, 1 MiB by default) and from there into proxy_logs,
// usage_records, route_request_outcomes, proxy_log_bodies and audit rows.
func TestOversizedClientRequestIDIsBoundedBeforeStorage(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"c1","object":"chat.completion","model":"gpt-test","choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	defer upstream.Close()
	base, token, db := setupServer(t, upstream.URL)

	longID := strings.Repeat("A", 4096)
	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-test","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-Id", longID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d want 200", resp.StatusCode)
	}

	logs, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Model: "gpt-test", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) == 0 {
		t.Fatal("expected a proxy log row")
	}
	want := strings.Repeat("A", requestIDLimitForTest)
	for _, l := range logs {
		if len(l.RequestID) > requestIDLimitForTest {
			t.Fatalf("unbounded request_id stored: len=%d", len(l.RequestID))
		}
		if l.RequestID == want {
			return
		}
	}
	t.Fatalf("expected clipped request_id of %d bytes, got %q", requestIDLimitForTest, logs[0].RequestID)
}

// Non-ASCII or control-laden request ids are discarded so chi generates a fresh
// server-side id instead of persisting arbitrary bytes.
func TestMalformedClientRequestIDIsReplaced(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"c2","object":"chat.completion","model":"gpt-test","choices":[{"message":{"role":"assistant","content":"ok"}}]}`))
	}))
	defer upstream.Close()
	base, token, db := setupServer(t, upstream.URL)

	badID := "客户请求-123"
	req, err := http.NewRequest(http.MethodPost, base+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-test","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-Id", badID)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d want 200", resp.StatusCode)
	}

	logs, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Model: "gpt-test", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(logs) == 0 {
		t.Fatal("expected a proxy log row")
	}
	got := logs[0].RequestID
	if got == badID {
		t.Fatalf("non-ASCII request_id was stored verbatim: %q", got)
	}
	if got == "" || len(got) > requestIDLimitForTest {
		t.Fatalf("expected a generated bounded request_id, got %q", got)
	}
	for i := 0; i < len(got); i++ {
		if got[i] < 0x21 || got[i] > 0x7e {
			t.Fatalf("generated request_id contains unexpected byte 0x%02x: %q", got[i], got)
		}
	}
}
