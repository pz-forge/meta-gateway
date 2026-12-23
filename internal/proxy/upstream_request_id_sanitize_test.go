package proxy

import (
	"strings"
	"testing"
)

func TestSanitizeUpstreamRequestID(t *testing.T) {
	clipped := strings.Repeat("U", UpstreamRequestIDLimit)
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{"normal id kept", "req_abc-123", "req_abc-123"},
		{"surrounding spaces trimmed", "  req_abc  ", "req_abc"},
		{"empty stays empty", "   ", ""},
		{"oversized clipped to limit", strings.Repeat("U", 4096), clipped},
		{"non-ascii rejected", "上游-request-123", ""},
		{"control byte rejected", "req\x01id", ""},
		{"internal space rejected", "req id", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := SanitizeUpstreamRequestID(tc.raw)
			if got != tc.want {
				t.Fatalf("SanitizeUpstreamRequestID(%q) = %q, want %q", tc.raw, got, tc.want)
			}
			if len(got) > UpstreamRequestIDLimit {
				t.Fatalf("result exceeds limit: len=%d", len(got))
			}
		})
	}
}
