package webhook

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestRetryAfterFromResponse(t *testing.T) {
	cases := []struct {
		name   string
		status int
		header string
		body   string
		want   time.Duration
	}{
		{"header seconds", 429, "3", "", 3 * time.Second},
		{"telegram retry_after", 429, "", `{"ok":false,"error_code":429,"parameters":{"retry_after":7}}`, 7 * time.Second},
		{"header wins over body", 429, "2", `{"parameters":{"retry_after":9}}`, 2 * time.Second},
		{"no hint", 429, "", `{"ok":false}`, 0},
		{"zero header", 429, "0", "", 0},
		{"garbage header", 429, "soon", "", 0},
		{"non-429 ignores body", 503, "", `{"parameters":{"retry_after":4}}`, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{StatusCode: tc.status, Header: http.Header{}}
			if tc.header != "" {
				resp.Header.Set("Retry-After", tc.header)
			}
			if got := retryAfterFromResponse(resp, tc.body); got != tc.want {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
		})
	}
}

// TestSendAlertHonorsRetryAfter proves the single retry waits for the upstream
// Retry-After hint instead of the fixed 500ms. The server replays 429 unless the
// retry arrives at least 1.8s after the first attempt, so the old fixed-delay
// retry (500ms) earns a second 429 and drops the alert.
func TestSendAlertHonorsRetryAfter(t *testing.T) {
	var hits atomic.Int32
	var firstAt atomic.Value // time.Time

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			firstAt.Store(time.Now())
			w.Header().Set("Retry-After", "2")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		if time.Since(firstAt.Load().(time.Time)) < 1800*time.Millisecond {
			// Retried too early: rate limit is still in force.
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	n := New("", 0)
	n.SetAlertConfig(AlertConfig{WebhookURL: srv.URL})

	res := n.SendAlertResult(context.Background(), AlertWarning, "channel down", "boom")
	if !res.Delivered {
		t.Fatalf("alert dropped after honoring Retry-After: %s", res.Reason)
	}
	if hits.Load() < 2 {
		t.Fatalf("expected a retry, got %d attempts", hits.Load())
	}
}
