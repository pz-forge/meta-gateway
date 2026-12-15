package observability

import (
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Registry struct {
	mu            sync.Mutex
	requests      map[string]uint64
	duration      map[string]float64
	rate          map[string]uint64
	responseCache map[string]uint64
	routing       map[string]uint64
	accountErrors map[string]uint64
}

func NewRegistry() *Registry {
	return &Registry{
		requests:      make(map[string]uint64),
		duration:      make(map[string]float64),
		rate:          make(map[string]uint64),
		responseCache: make(map[string]uint64),
		routing:       make(map[string]uint64),
		accountErrors: make(map[string]uint64),
	}
}

func (r *Registry) ObserveHTTP(method, route string, status int, elapsed time.Duration) {
	key := labels(method, route, statusClass(status))
	r.mu.Lock()
	r.requests[key]++
	r.duration[key] += elapsed.Seconds()
	r.mu.Unlock()
}

func (r *Registry) RateLimited(scope string) {
	r.mu.Lock()
	r.rate[labels(scope)]++
	r.mu.Unlock()
}

// ResponseCache counts exact-match response cache lookups by result ("hit" or
// "miss").
func (r *Registry) ResponseCache(result string) {
	r.mu.Lock()
	if r.responseCache == nil {
		r.responseCache = make(map[string]uint64)
	}
	r.responseCache[result]++
	r.mu.Unlock()
}

// RoutingDecision counts routing decisions by the route's routing_mode.
func (r *Registry) RoutingDecision(mode string) {
	if mode == "" {
		mode = "unknown"
	}
	r.mu.Lock()
	if r.routing == nil {
		r.routing = make(map[string]uint64)
	}
	r.routing[mode]++
	r.mu.Unlock()
}

// UpstreamAccountError counts upstream 4xx classified as account-level failures
// (out of quota/balance, account not linked, suspended) by HTTP status.
func (r *Registry) UpstreamAccountError(status int) {
	key := strconv.Itoa(status)
	r.mu.Lock()
	if r.accountErrors == nil {
		r.accountErrors = make(map[string]uint64)
	}
	r.accountErrors[key]++
	r.mu.Unlock()
}

func (r *Registry) WritePrometheus(w io.Writer, ready bool) error {
	r.mu.Lock()
	requests := maps.Clone(r.requests)
	durations := maps.Clone(r.duration)
	rate := maps.Clone(r.rate)
	responseCache := maps.Clone(r.responseCache)
	routing := maps.Clone(r.routing)
	accountErrors := maps.Clone(r.accountErrors)
	r.mu.Unlock()
	if _, err := fmt.Fprintln(w, "# TYPE meta_gateway_ready gauge"); err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "meta_gateway_ready %d\n", boolInt(ready)); err != nil {
		return err
	}
	if _, err := fmt.Fprintln(w, "# TYPE meta_gateway_http_requests_total counter"); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(requests)) {
		parts := strings.Split(key, "\x00")
		fmt.Fprintf(w, "meta_gateway_http_requests_total{method=%s,route=%s,status_class=%s} %d\n", quote(parts[0]), quote(parts[1]), quote(parts[2]), requests[key])
	}
	if _, err := fmt.Fprintln(w, "# TYPE meta_gateway_http_request_duration_seconds_sum counter"); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(durations)) {
		parts := strings.Split(key, "\x00")
		fmt.Fprintf(w, "meta_gateway_http_request_duration_seconds_sum{method=%s,route=%s,status_class=%s} %s\n", quote(parts[0]), quote(parts[1]), quote(parts[2]), strconv.FormatFloat(durations[key], 'f', 6, 64))
	}
	if _, err := fmt.Fprintln(w, "# TYPE meta_gateway_rate_limit_rejections_total counter"); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(rate)) {
		fmt.Fprintf(w, "meta_gateway_rate_limit_rejections_total{scope=%s} %d\n", quote(key), rate[key])
	}
	if _, err := fmt.Fprintln(w, "# TYPE meta_gateway_response_cache_requests_total counter"); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(responseCache)) {
		fmt.Fprintf(w, "meta_gateway_response_cache_requests_total{result=%s} %d\n", quote(key), responseCache[key])
	}
	if _, err := fmt.Fprintln(w, "# TYPE meta_gateway_routing_decisions_total counter"); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(routing)) {
		fmt.Fprintf(w, "meta_gateway_routing_decisions_total{mode=%s} %d\n", quote(key), routing[key])
	}
	if _, err := fmt.Fprintln(w, "# TYPE meta_gateway_upstream_account_errors_total counter"); err != nil {
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(accountErrors)) {
		fmt.Fprintf(w, "meta_gateway_upstream_account_errors_total{status=%s} %d\n", quote(key), accountErrors[key])
	}
	return nil
}

func statusClass(status int) string {
	if status < 100 || status > 599 {
		return "unknown"
	}
	return strconv.Itoa(status/100) + "xx"
}
func labels(values ...string) string { return strings.Join(values, "\x00") }
func quote(value string) string      { return strconv.Quote(value) }
func boolInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
