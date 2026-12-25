package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

// The channel stream policy synthesizes streaming for OpenAI-shaped chat
// exchanges. The legacy /completions path has neither `stream_options` nor a
// `message` shape, so applying the policy there used to inject an unrecognized
// `stream_options.include_usage` argument and then aggregate the stream into
// `choices[].message` — a body a legacy client cannot read. The policy must
// leave that path alone.

const legacyCompletion = `{"id":"cmpl-1","object":"text_completion","created":1,"model":"model","choices":[{"index":0,"text":"legacy hello","finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":2,"total_tokens":4}}`

type legacyRelay struct {
	mu     sync.Mutex
	bodies []string
	urls   []string
}

func (r *legacyRelay) answer(url string, body []byte) *relay.Result {
	r.mu.Lock()
	r.bodies = append(r.bodies, string(body))
	r.urls = append(r.urls, url)
	r.mu.Unlock()
	return &relay.Result{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(legacyCompletion)),
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		LatencyMs:  3,
	}
}

func (r *legacyRelay) ChatCompletionsContext(_ context.Context, url, _ string, body []byte, _ bool) *relay.Result {
	return r.answer(url, body)
}

func (r *legacyRelay) ForwardContext(_ context.Context, _, url, _ string, body []byte) *relay.Result {
	return r.answer(url, body)
}

func (r *legacyRelay) ForwardWithHeaders(_ context.Context, _, url string, _ http.Header, body []byte) *relay.Result {
	return r.answer(url, body)
}

func TestStreamPolicyLeavesLegacyCompletionsAlone(t *testing.T) {
	upstream := &legacyRelay{}
	service, db, _, _ := setupProxy(t, upstream)
	service.SetAdapterRegistry(adapters.NewRegistry(nil))

	channels, err := db.Channel.List()
	if err != nil {
		t.Fatal(err)
	}
	for i := range channels {
		channels[i].StreamPolicy = domain.StreamPolicyForceStream
		if err := db.Channel.Update(&channels[i]); err != nil {
			t.Fatal(err)
		}
	}

	result := service.ChatCompletions(context.Background(), Request{
		RequestID:  "req-legacy-completions",
		OpenAIPath: "completions",
		Model:      "model",
		Body:       []byte(`{"model":"model","prompt":"hi"}`),
	})
	if result.Err != nil {
		t.Fatalf("unexpected error: %v", result.Err)
	}
	if len(upstream.bodies) != 1 {
		t.Fatalf("upstream calls = %d, want 1", len(upstream.bodies))
	}
	sent := upstream.bodies[0]
	if strings.Contains(sent, `"stream":true`) {
		t.Fatalf("upstream body = %s, legacy completions must not be forced into a stream", sent)
	}
	if strings.Contains(sent, "stream_options") {
		t.Fatalf("upstream body = %s, legacy completions has no stream_options argument", sent)
	}

	raw, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	var parsed struct {
		Choices []struct {
			Text    string         `json:"text"`
			Message map[string]any `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("decode: %v %s", err, raw)
	}
	if len(parsed.Choices) != 1 || parsed.Choices[0].Text != "legacy hello" || parsed.Choices[0].Message != nil {
		t.Fatalf("client body = %s, want the untouched text_completion shape", raw)
	}
}
