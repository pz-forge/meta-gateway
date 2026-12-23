package adapters

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
)

type headerOverrideKey struct{}

// WithHeaderOverride carries a channel's header_override JSON through the
// context so model discovery passes send the same custom headers as relay
// traffic. Channels behind a WAF or an upstream that expects extra headers
// (User-Agent, HTTP-Referer, ...) otherwise pass relay calls but fail listing.
func WithHeaderOverride(ctx context.Context, raw string) context.Context {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ctx
	}
	return context.WithValue(ctx, headerOverrideKey{}, raw)
}

// ApplyHeaderOverride merges the context's override map onto req. Hop-by-hop
// and framing headers are skipped, matching the relay-side override rules.
func ApplyHeaderOverride(ctx context.Context, req *http.Request) {
	raw, _ := ctx.Value(headerOverrideKey{}).(string)
	if raw == "" || req == nil {
		return
	}
	var overrides map[string]string
	if err := json.Unmarshal([]byte(raw), &overrides); err != nil {
		return
	}
	for name, value := range overrides {
		key := http.CanonicalHeaderKey(strings.TrimSpace(name))
		if key == "" || !overrideAllowedHeader(key) {
			continue
		}
		req.Header.Set(key, value)
	}
}

func overrideAllowedHeader(key string) bool {
	switch key {
	case "Host", "Content-Length", "Connection", "Keep-Alive", "Proxy-Authenticate",
		"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade":
		return false
	}
	return true
}
