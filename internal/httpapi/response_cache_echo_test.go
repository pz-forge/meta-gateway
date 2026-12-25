package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/proxy"
)

// A cached body that came from a request whose parameters were rewritten must
// keep saying so on replay: otherwise the caller sees a plainer answer than it
// asked for with no explanation, exactly the confusion X-Meta-Adapted-Params was
// added to remove.
func TestResponseCacheReplaysEchoHeaders(t *testing.T) {
	c := newResponseCache(time.Minute, 8, 64<<10)

	header := http.Header{}
	header.Set(proxy.AdaptedParamsEchoHeader, "drop:response_format")
	header.Set(proxy.DroppedToolsEchoHeader, "web_search")
	header.Set("Content-Type", "application/json")

	c.put("k", 200, "application/json", []byte(`{"ok":true}`), header, time.Minute)

	entry, ok := c.get("k")
	if !ok {
		t.Fatalf("entry missing right after put")
	}
	if got := entry.echo[proxy.AdaptedParamsEchoHeader]; got != "drop:response_format" {
		t.Fatalf("adapted params echo = %q", got)
	}
	if got := entry.echo[proxy.DroppedToolsEchoHeader]; got != "web_search" {
		t.Fatalf("dropped tools echo = %q", got)
	}
}

// Nothing to report, nothing replayed: an empty echo must not turn into headers.
func TestResponseCacheWithoutEchoStoresNothing(t *testing.T) {
	c := newResponseCache(time.Minute, 8, 64<<10)

	c.put("k", 200, "application/json", []byte(`{"ok":true}`), nil, time.Minute)

	entry, ok := c.get("k")
	if !ok {
		t.Fatalf("entry missing right after put")
	}
	if len(entry.echo) != 0 {
		t.Fatalf("echo = %v, want empty", entry.echo)
	}
}

// Replay writes the stored echo headers onto the response.
func TestReplayCachedResponseRestoresEchoHeaders(t *testing.T) {
	h := &RelayHandler{responseCache: newResponseCache(time.Minute, 8, 64<<10)}

	header := http.Header{}
	header.Set(proxy.AdaptedParamsEchoHeader, "drop:temperature")
	h.responseCache.put("k", 200, "application/json", []byte(`{"ok":true}`), header, time.Minute)

	entry, _ := h.responseCache.get("k")
	rec := httptest.NewRecorder()
	h.replayCachedResponse(rec, proxy.Request{}, entry, true)

	if got := rec.Header().Get(proxy.AdaptedParamsEchoHeader); got != "drop:temperature" {
		t.Fatalf("replayed adapted-params echo = %q, want drop:temperature", got)
	}
}
