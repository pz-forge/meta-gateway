package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

// A forced upstream stream that stops before the generation finished used to be
// aggregated into whatever had arrived so far and handed to the non-streaming
// client as a 200: half an answer, finish_reason null, no failover. Both the
// "connection just ended" shape and the "error frame mid-answer" shape are
// upstream faults, so the walk has to fail over instead.

const truncatedSSE = `data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{"role":"assistant","content":"half an ans"},"finish_reason":null}]}

`

func TestAggregateChatStreamRejectsTruncatedStream(t *testing.T) {
	_, err := aggregateChatStream(strings.NewReader(truncatedSSE))
	if !errors.Is(err, ErrStreamTruncated) {
		t.Fatalf("err = %v, want ErrStreamTruncated", err)
	}
}

func TestAggregateChatStreamRejectsMidStreamErrorFrame(t *testing.T) {
	body := truncatedSSE + `data: {"error":{"message":"upstream overloaded","type":"server_error"}}` + "\n\n"
	_, err := aggregateChatStream(strings.NewReader(body))
	if !errors.Is(err, ErrStreamTruncated) {
		t.Fatalf("err = %v, want ErrStreamTruncated", err)
	}
	if !strings.Contains(err.Error(), "upstream overloaded") {
		t.Fatalf("err = %v, want the upstream message", err)
	}
}

// A finish_reason without the [DONE] sentinel is still a finished answer: some
// OpenAI-compatible upstreams simply close the connection. Keep accepting it so
// the new truncation guard does not break those channels.
func TestAggregateChatStreamKeepsAnswerWithoutDoneMarker(t *testing.T) {
	body := truncatedSSE + `data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}` + "\n\n"
	out, err := aggregateChatStream(strings.NewReader(body))
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	var parsed struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("decode: %v %s", err, out)
	}
	if len(parsed.Choices) != 1 || parsed.Choices[0].FinishReason != "stop" || parsed.Choices[0].Message.Content != "half an ans" {
		t.Fatalf("aggregated = %s", out)
	}
}

// cutStreamRelay answers the "high" upstream with a stream that is cut mid
// answer and the "low" upstream with a complete one.
type cutStreamRelay struct {
	mu    sync.Mutex
	calls []string
}

func (r *cutStreamRelay) answer(url string, body []byte) *relay.Result {
	r.mu.Lock()
	r.calls = append(r.calls, url)
	r.mu.Unlock()
	stream := truncatedSSE
	if strings.Contains(url, "low") {
		stream = stream + `data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":4,"total_tokens":7}}` + "\n\n" + "data: [DONE]\n\n"
	}
	return &relay.Result{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(stream)),
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		LatencyMs:  5,
	}
}

func (r *cutStreamRelay) ChatCompletionsContext(_ context.Context, url, _ string, body []byte, _ bool) *relay.Result {
	return r.answer(url, body)
}

func (r *cutStreamRelay) ForwardContext(_ context.Context, _, url, _ string, body []byte) *relay.Result {
	return r.answer(url, body)
}

func (r *cutStreamRelay) ForwardWithHeaders(_ context.Context, _, url string, _ http.Header, body []byte) *relay.Result {
	return r.answer(url, body)
}

func TestTruncatedForcedStreamFailsOver(t *testing.T) {
	upstream := &cutStreamRelay{}
	service, db, _, _ := setupProxy(t, upstream)
	service.SetAdapterRegistry(adapters.NewRegistry(nil))

	channels, err := db.Channel.List()
	if err != nil {
		t.Fatal(err)
	}
	if len(channels) < 2 {
		t.Fatalf("fixture has %d channels, want 2", len(channels))
	}
	for i := range channels {
		if channels[i].Name == "high" {
			channels[i].BaseURL = "http://high.example"
		} else {
			channels[i].BaseURL = "http://low.example"
		}
		channels[i].StreamPolicy = domain.StreamPolicyForceStream
		if err := db.Channel.Update(&channels[i]); err != nil {
			t.Fatal(err)
		}
	}

	result := service.ChatCompletions(context.Background(), Request{
		RequestID:  "req-agg-truncated",
		OpenAIPath: "chat/completions",
		Model:      "model",
		Body:       []byte(`{"model":"model","messages":[{"role":"user","content":"hi"}]}`),
	})
	if result.Err != nil && !errors.Is(result.Err, ErrStreamTruncated) {
		t.Fatalf("unexpected error: %v", result.Err)
	}
	raw, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	body := string(raw)
	if !strings.Contains(body, "half an ans") {
		t.Fatalf("body = %s, want the forwarded answer", body)
	}
	if strings.Contains(body, `"finish_reason":null`) {
		t.Fatalf("body = %s, finish_reason must not be null", body)
	}
	if len(upstream.calls) < 2 {
		t.Fatalf("calls = %v, want the cut upstream and then its sibling", upstream.calls)
	}
	if !strings.Contains(upstream.calls[0], "high") || !strings.Contains(upstream.calls[len(upstream.calls)-1], "low") {
		t.Fatalf("calls = %v, want the cut upstream first and the healthy sibling last", upstream.calls)
	}
}
