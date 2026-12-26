package proxy

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/usage"
)

// A preserved response is replayed later, so everything the reader learned
// about the call has to survive the copy. Rebuilding the result field by field
// dropped the metering closure: the call was then billed from the prompt
// estimate instead of the upstream's own usage block, and a 200 that the
// duplicate-reasoning guard had flagged arrived at delivery looking clean.
func TestPreserveKeepsWhatTheReaderLearned(t *testing.T) {
	in := &relay.Result{
		AttemptLogID:   4711,
		StatusCode:     200,
		Header:         map[string][]string{"X-Upstream": {"one"}},
		LatencyMs:      120,
		FirstByteMs:    80,
		PromptEstimate: 33,
		StreamAnomaly:  true,
		Body:           io.NopCloser(strings.NewReader("hello")),
		MeteredUsage: func() usage.Tokens {
			return usage.Tokens{PromptTokens: 5, CompletionTokens: 6, TotalTokens: 11}
		},
	}

	out := preserve(in)
	if out == nil {
		t.Fatal("preserve returned nil for a body-carrying result")
	}
	if out.AttemptLogID != 4711 || out.StatusCode != 200 || out.LatencyMs != 120 {
		t.Fatalf("identity fields lost: %+v", out)
	}
	if out.FirstByteMs != 80 {
		t.Fatalf("first byte = %d, want 80", out.FirstByteMs)
	}
	if out.PromptEstimate != 33 {
		t.Fatalf("prompt estimate = %d, want 33", out.PromptEstimate)
	}
	if !out.StreamAnomaly {
		t.Fatal("duplicate-reasoning flag lost")
	}
	if out.MeteredUsage == nil {
		t.Fatal("metered usage dropped: the call would be billed from the prompt estimate")
	}
	if got := out.MeteredUsage(); got.TotalTokens != 11 {
		t.Fatalf("metered usage = %+v, want total 11", got)
	}
	if out.Err != nil {
		t.Fatalf("unexpected error: %v", out.Err)
	}

	// The replay body must be the buffered bytes, and the header a copy so the
	// caller cannot mutate the upstream's map through the preserved result.
	body, err := io.ReadAll(out.Body)
	if err != nil || string(body) != "hello" {
		t.Fatalf("replayed body = %q, err=%v", body, err)
	}
	out.Header.Set("X-Upstream", "two")
	if in.Header.Get("X-Upstream") != "one" {
		t.Fatal("preserved result shares the upstream header map")
	}
}

func TestPreserveKeepsMeteringWhenTheBodyReadFails(t *testing.T) {
	in := &relay.Result{
		StatusCode: 200,
		LatencyMs:  10,
		Body:       io.NopCloser(errReader{}),
		MeteredUsage: func() usage.Tokens {
			return usage.Tokens{PromptTokens: 1, CompletionTokens: 2, TotalTokens: 3}
		},
	}

	out := preserve(in)
	if out.Err == nil {
		t.Fatal("want the read error surfaced")
	}
	if out.MeteredUsage == nil || out.MeteredUsage().TotalTokens != 3 {
		t.Fatal("metered usage lost on the error path")
	}
	if out.Body != nil {
		t.Fatal("a failed preserve must not hand back a body")
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("upstream reset") }
