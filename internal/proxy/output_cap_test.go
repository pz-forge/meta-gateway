package proxy

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/routing"
	"github.com/lan/meta-gateway/internal/store"
)

func outputCapCandidate(memberID, channelID int64, upstream string) routing.Evaluation {
	return routing.Evaluation{
		Eligible: true,
		Candidate: domain.RoutingCandidate{
			Member:       domain.RouteMember{ID: memberID, ChannelID: channelID},
			Channel:      domain.Channel{ID: channelID, Name: "ch"},
			ModelPattern: upstream,
		},
	}
}

// TestLearnedOutputCapRoundTripAndTTL covers the persistence key
// (channel, upstream model) and the staleness window: a fresh observation is
// enforced, a stale one is ignored so an upstream that raised its ceiling gets
// retried.
func TestLearnedOutputCapRoundTripAndTTL(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{db: db}

	if got := s.learnedOutputCap(7, "deepseek-v4.1-flash"); got != 0 {
		t.Fatalf("no observation should mean cap 0, got %d", got)
	}
	s.learnChannelOutputCap(7, "deepseek-v4.1-flash", 909, "relay")
	if got := s.learnedOutputCap(7, "deepseek-v4.1-flash"); got != 909 {
		t.Fatalf("learned cap = %d, want 909", got)
	}
	// Keyed per model: a sibling model on the same channel is unaffected.
	if got := s.learnedOutputCap(7, "glm-5.3"); got != 0 {
		t.Fatalf("sibling model cap = %d, want 0", got)
	}
	// Invalid writes are no-ops.
	s.learnChannelOutputCap(0, "deepseek-v4.1-flash", 100, "relay")
	s.learnChannelOutputCap(7, "", 100, "relay")
	s.learnChannelOutputCap(7, "deepseek-v4.1-flash", 0, "relay")
	if got := s.learnedOutputCap(7, "deepseek-v4.1-flash"); got != 909 {
		t.Fatalf("invalid writes changed the cap: %d", got)
	}

	// Age the observation past the TTL: the cap is ignored, not deleted.
	if _, err := db.Exec(`UPDATE channel_output_caps SET last_seen = '2020-01-01T00:00:00Z'`); err != nil {
		t.Fatal(err)
	}
	if got := s.learnedOutputCap(7, "deepseek-v4.1-flash"); got != 0 {
		t.Fatalf("stale cap = %d, want 0 (TTL expired)", got)
	}
	// A nil DB is tolerated.
	if got := (&Service{}).learnedOutputCap(7, "deepseek-v4.1-flash"); got != 0 {
		t.Fatalf("nil db cap = %d, want 0", got)
	}
}

// TestHasUncappedAlternative is the guard that decides whether the cap gate
// may skip the current member: only when another eligible candidate can serve
// the request within its own learned ceiling.
func TestHasUncappedAlternative(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	s := &Service{db: db, now: time.Now}

	const model = "deepseek-v4.1-flash"
	decision := routing.Decision{Explanation: routing.Explanation{Candidates: []routing.Evaluation{
		outputCapCandidate(1, 7, model),
		outputCapCandidate(2, 8, model),
	}}}
	excluded := map[int64]struct{}{}

	// No caps anywhere: the sibling is an uncapped alternative.
	if !s.hasUncappedAlternative(decision, 1, 4096, excluded) {
		t.Fatal("uncapped sibling should count as an alternative")
	}

	// Sibling capped at 909: a 4096-token request must not be sent there.
	s.learnChannelOutputCap(8, model, 909, "relay")
	if s.hasUncappedAlternative(decision, 1, 4096, excluded) {
		t.Fatal("capped sibling must not count for a 4096-token request")
	}
	// An anonymous (unbounded) request is also at risk of exceeding the cap.
	if s.hasUncappedAlternative(decision, 1, 0, excluded) {
		t.Fatal("capped sibling must not count for an unbounded request")
	}
	// A request that fits within the sibling's ceiling is fine.
	if !s.hasUncappedAlternative(decision, 1, 512, excluded) {
		t.Fatal("request within the sibling's ceiling should count")
	}
	// An already-excluded sibling is not a fallback.
	if s.hasUncappedAlternative(decision, 1, 4096, map[int64]struct{}{2: {}}) {
		t.Fatal("excluded sibling must not count")
	}
	// The current member is never its own alternative.
	sameOnly := routing.Decision{Explanation: routing.Explanation{Candidates: []routing.Evaluation{
		outputCapCandidate(1, 7, model),
		{Eligible: false, Candidate: outputCapCandidate(1, 7, model).Candidate},
	}}}
	if s.hasUncappedAlternative(sameOnly, 1, 512, excluded) {
		t.Fatal("current member must not count as its own alternative")
	}
	// Ineligible siblings are skipped.
	decision.Explanation.Candidates[1].Eligible = false
	if s.hasUncappedAlternative(decision, 1, 512, excluded) {
		t.Fatal("ineligible sibling must not count")
	}
}

// TestLearnedCapGateSkipsCappedMemberWithSibling covers the routing payoff: a
// member whose channel is known to silently cut answers at 909 tokens is
// skipped for a 4096-token request when another member can serve it, so the
// user's essay is not truncated mid-sentence.
func TestLearnedCapGateSkipsCappedMemberWithSibling(t *testing.T) {
	ok := `{"choices":[{"message":{"role":"assistant","content":"whole answer"},"finish_reason":"stop"}],"usage":{"completion_tokens":120}}`
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, ok)}}
	service, db, highMemberID, _ := setupProxy(t, upstream)

	highMember, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	service.learnChannelOutputCap(highMember.ChannelID, "model", 909, "relay")

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-cap-skip",
		Model:     "model",
		Body:      []byte(`{"model":"model","max_tokens":4096,"messages":[{"role":"user","content":"write a long essay"}]}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	drainCapBody(t, result.Body)
	if len(upstream.calls) != 1 || upstream.calls[0] != "https://low.example/v1/chat/completions" {
		t.Fatalf("calls = %v, want the uncapped sibling https://low.example", upstream.calls)
	}
}

// TestLearnedCapGateStillServesWhenAllCapped: the gate must never turn a
// learned ceiling into a hard failure. With no uncapped alternative the capped
// member still serves the request (partial output beats an error), and a
// request that fits the ceiling is never skipped either.
func TestLearnedCapGateStillServesWhenAllCapped(t *testing.T) {
	ok := `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"completion_tokens":120}}`
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, ok)}}
	service, db, highMemberID, lowMemberID := setupProxy(t, upstream)

	highMember, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	lowMember, err := db.RouteMember.GetByID(lowMemberID)
	if err != nil {
		t.Fatal(err)
	}
	service.learnChannelOutputCap(highMember.ChannelID, "model", 909, "relay")
	service.learnChannelOutputCap(lowMember.ChannelID, "model", 909, "relay")

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-cap-all",
		Model:     "model",
		Body:      []byte(`{"model":"model","max_tokens":4096,"messages":[{"role":"user","content":"long"}]}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	drainCapBody(t, result.Body)
	if len(upstream.calls) != 1 || upstream.calls[0] != "https://high.example/v1/chat/completions" {
		t.Fatalf("calls = %v, want the capped high member to serve", upstream.calls)
	}

	// A request within the ceiling is served by the high member even though
	// the sibling is uncapped.
	okBody := `{"choices":[{"message":{"role":"assistant","content":"fits"},"finish_reason":"stop"}],"usage":{"completion_tokens":200}}`
	upstream.results = append(upstream.results, response(http.StatusOK, okBody))
	result = service.ChatCompletions(context.Background(), Request{
		RequestID: "req-cap-fits",
		Model:     "model",
		Body:      []byte(`{"model":"model","max_tokens":512,"messages":[{"role":"user","content":"short"}]}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	drainCapBody(t, result.Body)
	if len(upstream.calls) != 2 || upstream.calls[1] != "https://high.example/v1/chat/completions" {
		t.Fatalf("calls = %v, want the high member to serve within its ceiling", upstream.calls)
	}
}

// TestLearnedCapGateBypassedForProbes: probe and acceptance traffic is exempt
// from the gate, otherwise the long-output acceptance call could never reach a
// capped member to (re)measure or verify its ceiling.
func TestLearnedCapGateBypassedForProbes(t *testing.T) {
	ok := `{"choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"completion_tokens":10}}`
	upstream := &queuedRelay{results: []*relay.Result{response(http.StatusOK, ok)}}
	service, db, highMemberID, _ := setupProxy(t, upstream)

	highMember, err := db.RouteMember.GetByID(highMemberID)
	if err != nil {
		t.Fatal(err)
	}
	service.learnChannelOutputCap(highMember.ChannelID, "model", 909, "relay")

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-cap-probe",
		Model:     "model",
		Probe:     true,
		Body:      []byte(`{"model":"model","max_tokens":2048,"messages":[{"role":"user","content":"long"}]}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	drainCapBody(t, result.Body)
	if len(upstream.calls) != 1 || upstream.calls[0] != "https://high.example/v1/chat/completions" {
		t.Fatalf("calls = %v, want the capped high member for a probe", upstream.calls)
	}
}

func drainCapBody(t *testing.T, body io.ReadCloser) {
	t.Helper()
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, body)
	_ = body.Close()
}
