package proxy

import (
	"net/http"
	"testing"
	"time"
)

func TestRetryAfterCooldownCapped(t *testing.T) {
	now := time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC)
	base := 30 * time.Second
	cases := []struct {
		value string
		want  time.Duration
	}{
		{"120", 120 * time.Second},
		{"999999999", maxRetryAfterCooldown},
		{"9223372037", maxRetryAfterCooldown},
		{now.Add(720 * time.Hour).Format(http.TimeFormat), maxRetryAfterCooldown},
		{now.Add(time.Minute).Format(http.TimeFormat), time.Minute},
		{"0", base},
		{"-5", base},
		{"soon", base},
	}
	for _, c := range cases {
		h := http.Header{}
		h.Set("Retry-After", c.value)
		if got := retryAfterCooldown(h, now, base); got != c.want {
			t.Fatalf("Retry-After %q -> %s, want %s", c.value, got, c.want)
		}
	}
	if got := retryAfterCooldown(http.Header{}, now, base); got != base {
		t.Fatalf("empty header -> %s, want %s", got, base)
	}
}
