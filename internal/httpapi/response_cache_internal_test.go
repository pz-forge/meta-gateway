package httpapi

import (
	"net/http"
	"testing"
	"time"
)

func TestResponseCacheControlTTLCapped(t *testing.T) {
	body := []byte(`{"model":"gpt-4o","messages":[{"role":"user","content":"hi"}]}`)
	h := http.Header{}
	h.Set("X-Meta-Cache-Control", "999999999")
	ttl, reason := responseCacheDecision(h, "chat/completions", body, time.Minute, false)
	if ttl != responseCacheMaxControlTTL {
		t.Fatalf("ttl = %s (%q), want cap %s", ttl, reason, responseCacheMaxControlTTL)
	}
	h.Set("X-Meta-Cache-Control", "9223372037")
	if ttl, _ := responseCacheDecision(h, "chat/completions", body, time.Minute, false); ttl != responseCacheMaxControlTTL {
		t.Fatalf("overflow ttl = %s, want cap", ttl)
	}
	h.Set("X-Meta-Cache-Control", "60")
	if ttl, _ := responseCacheDecision(h, "chat/completions", body, 5*time.Minute, false); ttl != time.Minute {
		t.Fatalf("explicit 60s ttl = %s", ttl)
	}
}
