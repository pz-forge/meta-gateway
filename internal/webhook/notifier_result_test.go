package webhook

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestSendAlertResultReportsWebhookFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"message":"chat not found"}`))
	}))
	defer srv.Close()
	n := New("", 0)
	n.SetAlertConfig(AlertConfig{WebhookURL: srv.URL, CooldownSeconds: 60})
	res := n.SendAlertResult(context.Background(), AlertWarning, "test title", "test message")
	if res.Delivered {
		t.Fatalf("delivered = true, want false")
	}
	if !strings.HasPrefix(res.Reason, "webhook: HTTP 400") || !strings.Contains(res.Reason, "chat not found") {
		t.Fatalf("reason = %q", res.Reason)
	}
}

func TestSendAlertResultNoChannel(t *testing.T) {
	n := New("", 0)
	res := n.SendAlertResult(context.Background(), AlertWarning, "t", "m")
	if res.Delivered || res.Reason != "no_channel" {
		t.Fatalf("res = %+v", res)
	}
}

func TestSendAlertResultCooldownSuppressed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	n := New("", 0)
	n.SetAlertConfig(AlertConfig{WebhookURL: srv.URL, CooldownSeconds: 3600})
	first := n.SendAlertResult(context.Background(), AlertWarning, "t", "m")
	if !first.Delivered || first.Reason != "" {
		t.Fatalf("first = %+v", first)
	}
	second := n.SendAlertResult(context.Background(), AlertWarning, "t", "m")
	if second.Delivered || second.Reason != "cooldown_suppressed" {
		t.Fatalf("second = %+v", second)
	}
}

func TestSendAlertResultUnreachableWebhook(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	target := srv.URL
	srv.Close()
	n := New("", 0)
	n.SetAlertConfig(AlertConfig{WebhookURL: target})
	res := n.SendAlertResult(context.Background(), AlertWarning, "t", "m")
	if res.Delivered || !strings.HasPrefix(res.Reason, "webhook: ") || len(res.Reason) <= len("webhook: ") {
		t.Fatalf("res = %+v", res)
	}
}

func TestClipReasonLimitsRunes(t *testing.T) {
	long := strings.Repeat("错误", 200)
	got := clipReason(long)
	if r := []rune(got); len(r) != 241 || r[len(r)-1] != '…' {
		t.Fatalf("clipped len = %d", len([]rune(got)))
	}
	if short := clipReason("  telegram: HTTP 400  "); short != "telegram: HTTP 400" {
		t.Fatalf("clipReason(short) = %q", short)
	}
}

func TestSendAlertRetriesTransient5xxOnce(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	n := New("", 0)
	n.SetAlertConfig(AlertConfig{WebhookURL: srv.URL})
	res := n.SendAlertResult(context.Background(), AlertWarning, "t", "m")
	if !res.Delivered || res.Reason != "" {
		t.Fatalf("res = %+v", res)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("hits = %d, want 2", got)
	}
}

func TestSendAlertRetriesConnectionResetOnce(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			// Drop the TCP connection without a response, like the Telegram
			// "read: connection reset by peer" that lost an alert in production.
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
					return
				}
			}
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	n := New("", 0)
	n.SetAlertConfig(AlertConfig{WebhookURL: srv.URL})
	res := n.SendAlertResult(context.Background(), AlertWarning, "t", "m")
	if !res.Delivered || res.Reason != "" {
		t.Fatalf("res = %+v", res)
	}
	if got := hits.Load(); got != 2 {
		t.Fatalf("hits = %d, want 2", got)
	}
}

func TestSendAlertDoesNotRetryPermanent400(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"message":"chat not found"}`))
	}))
	defer srv.Close()
	n := New("", 0)
	n.SetAlertConfig(AlertConfig{WebhookURL: srv.URL})
	res := n.SendAlertResult(context.Background(), AlertWarning, "t", "m")
	if res.Delivered {
		t.Fatalf("delivered = true, want false")
	}
	if got := hits.Load(); got != 1 {
		t.Fatalf("hits = %d, want 1 (permanent 4xx must not be retried)", got)
	}
}
