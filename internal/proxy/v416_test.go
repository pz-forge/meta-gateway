package proxy

import (
	"io"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

func TestClassifyUpstreamProbeBlocked(t *testing.T) {
	probe := &relay.Result{
		StatusCode: 400,
		Body: io.NopCloser(strings.NewReader(
			`{"error":{"message":"anti_probe_blocked 反测活已拦截本次请求：短消息命中测活关键词","code":"anti_probe_blocked"}}`)),
	}
	category, retryable := classifyForChannel(probe, domain.RetryConfig{})
	if category != "upstream_probe_blocked" || !retryable {
		t.Fatalf("classify = (%q, %v), want (upstream_probe_blocked, true)", category, retryable)
	}
	if got := errorBriefForAttempt(probe, 400, category); got != "upstream_probe_blocked" {
		t.Fatalf("error brief = %q, want upstream_probe_blocked", got)
	}

	// Free-text Chinese body on a 403 is recognised too.
	probe403 := &relay.Result{
		StatusCode: 403,
		Body:       io.NopCloser(strings.NewReader("反测活已拦截本次请求：短消息命中测活关键词")),
	}
	if cat, ok := classifyForChannel(probe403, domain.RetryConfig{}); cat != "upstream_probe_blocked" || !ok {
		t.Fatalf("403 classify = (%q, %v), want (upstream_probe_blocked, true)", cat, ok)
	}

	// An ordinary 400 must not be misclassified as a probe block.
	normal := &relay.Result{
		StatusCode: 400,
		Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"invalid parameter: temperature"}}`)),
	}
	if cat, _ := classifyForChannel(normal, domain.RetryConfig{}); cat == "upstream_probe_blocked" {
		t.Fatalf("normal 400 classified as probe block")
	}

	// The detail fallback used when a category was not supplied maps the text
	// to the same brief.
	if got := fallbackErrorBrief(`{"error":{"message":"anti_probe_blocked 反测活已拦截本次请求"}}`); got != "upstream_probe_blocked" {
		t.Fatalf("fallback brief = %q, want upstream_probe_blocked", got)
	}
}
