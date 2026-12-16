package httpapi

import "testing"

func TestProbeRouteLoggingSkip(t *testing.T) {
	cases := []struct {
		route  string
		status int
		want   bool
	}{
		{"/readyz", 200, true},
		{"/healthz", 200, true},
		{"/healthz", 204, true},
		{"/readyz", 503, false},
		{"/healthz", 500, false},
		{"/readyz", 404, false},
		{"/admin/logs", 200, false},
		{"/v1/chat/completions", 200, false},
	}
	for _, c := range cases {
		if got := probeRouteLoggingSkip(c.route, c.status); got != c.want {
			t.Fatalf("probeRouteLoggingSkip(%q, %d) = %v, want %v", c.route, c.status, got, c.want)
		}
	}
}
