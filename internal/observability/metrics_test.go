package observability

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestRegistryUsesBoundedHTTPLabels(t *testing.T) {
	registry := NewRegistry()
	registry.ObserveHTTP("GET", "/admin/sites/{id}", 200, 25*time.Millisecond)
	registry.RateLimited("admin")
	var output bytes.Buffer
	if err := registry.WritePrometheus(&output, true); err != nil {
		t.Fatal(err)
	}
	text := output.String()
	for _, expected := range []string{`meta_gateway_ready 1`, `method="GET"`, `route="/admin/sites/{id}"`, `status_class="2xx"`, `scope="admin"`} {
		if !strings.Contains(text, expected) {
			t.Fatalf("missing %q in %s", expected, text)
		}
	}
}

func TestRegistryNewCounters(t *testing.T) {
	registry := NewRegistry()
	registry.ResponseCache("hit")
	registry.ResponseCache("hit")
	registry.ResponseCache("miss")
	registry.RoutingDecision("cost")
	registry.UpstreamAccountError(403)
	var output bytes.Buffer
	if err := registry.WritePrometheus(&output, true); err != nil {
		t.Fatal(err)
	}
	text := output.String()
	for _, expected := range []string{
		`meta_gateway_response_cache_requests_total{result="hit"} 2`,
		`meta_gateway_response_cache_requests_total{result="miss"} 1`,
		`meta_gateway_routing_decisions_total{mode="cost"} 1`,
		`meta_gateway_upstream_account_errors_total{status="403"} 1`,
	} {
		if !strings.Contains(text, expected) {
			t.Fatalf("missing %q in %s", expected, text)
		}
	}
}
