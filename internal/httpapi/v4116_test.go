package httpapi_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/config"
)

// A huge error page (think Cloudflare/proxy HTML) is not cacheable because of
// its status, not because of its size. It must land in unstored_status so the
// overflow counter keeps meaning "successful reply too large to cache".
func TestResponseCacheLargeErrorCountsAsStatusNotOverflow(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/html")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = io.WriteString(w, strings.Repeat("x", 8192))
	}))
	t.Cleanup(upstream.Close)

	base, token, _ := setupServerWithConfig(t, upstream.URL, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 1
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"huge error"}],"temperature":0}`
	if code, raw := rawDoChat(t, base, token, body); code == http.StatusOK {
		t.Fatalf("upstream 502 should not surface as 200, body=%s", raw)
	}

	stats := readCacheStats(t, base)
	if stats.UnstoredStatus != 1 {
		t.Fatalf("unstored_status=%d, want 1", stats.UnstoredStatus)
	}
	if stats.UnstoredOverflow != 0 {
		t.Fatalf("unstored_overflow=%d, want 0 (status must win over size)", stats.UnstoredOverflow)
	}
	if stats.Entries != 0 {
		t.Fatalf("entries = %d, want 0", stats.Entries)
	}
}

// The memory gauge must reflect the bytes actually kept and expose the
// per-entry cap, so the console can show "used / ceiling" honestly.
func TestResponseCacheStatsReportsBytesAndBodyCap(t *testing.T) {
	var calls int32
	reply := `{"id":"ok","choices":[{"message":{"role":"assistant","content":"fine"}}]}`
	upstream := newCountingUpstream(t, &calls, reply)
	base, token, _ := setupServerWithConfig(t, upstream, func(cfg *config.Config) {
		cfg.RelayResponseCacheSeconds = 60
		cfg.RelayResponseCacheMaxEntries = 16
		cfg.RelayResponseCacheMaxBodyKB = 64
	})

	body := `{"model":"gpt-test","messages":[{"role":"user","content":"bytes"}],"temperature":0}`
	if code, raw := rawDoChat(t, base, token, body); code != http.StatusOK {
		t.Fatalf("status=%d body=%s", code, raw)
	}

	stats := readCacheStats(t, base)
	if stats.Entries != 1 {
		t.Fatalf("entries = %d, want 1", stats.Entries)
	}
	if stats.Bytes != int64(len(reply)) {
		t.Fatalf("bytes = %d, want %d", stats.Bytes, len(reply))
	}
	if stats.MaxBodyBytes != 64<<10 {
		t.Fatalf("max_body_bytes = %d, want %d", stats.MaxBodyBytes, 64<<10)
	}
}
