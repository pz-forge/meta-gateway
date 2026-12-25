package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/relay"
)

// streamOnlyRelay behaves like the upstream that caused the production bug: it
// answers 400 {"code":11101,"msg":"Non-stream chat request is currently not
// supported"} unless the request body asks for a stream.
type streamOnlyRelay struct {
	mu     sync.Mutex
	bodies [][]byte
}

const streamOnlyRejectionBody = `{"code":11101,"msg":"Non-stream chat request is currently not supported"}`

const streamOnlyAnswerSSE = `data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{"role":"assistant","content":"hi there"},"finish_reason":null}]}

data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}

data: [DONE]

`

func (r *streamOnlyRelay) record(body []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.bodies = append(r.bodies, append([]byte(nil), body...))
}

func (r *streamOnlyRelay) sent() [][]byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([][]byte(nil), r.bodies...)
}

func (r *streamOnlyRelay) answer(body []byte) *relay.Result {
	if !bytes.Contains(body, []byte(`"stream":true`)) {
		return &relay.Result{
			StatusCode: http.StatusBadRequest,
			Body:       io.NopCloser(strings.NewReader(streamOnlyRejectionBody)),
			Header:     make(http.Header),
			LatencyMs:  3,
		}
	}
	return &relay.Result{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(streamOnlyAnswerSSE)),
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		LatencyMs:  5,
	}
}

func (r *streamOnlyRelay) ChatCompletionsContext(_ context.Context, _ string, _ string, body []byte, _ bool) *relay.Result {
	r.record(body)
	return r.answer(body)
}

func (r *streamOnlyRelay) ForwardContext(_ context.Context, _ string, _ string, _ string, body []byte) *relay.Result {
	r.record(body)
	return r.answer(body)
}

func (r *streamOnlyRelay) ForwardWithHeaders(_ context.Context, _, _ string, _ http.Header, body []byte) *relay.Result {
	r.record(body)
	return r.answer(body)
}

func streamOnlyRequest(requestID string) Request {
	return Request{
		RequestID:  requestID,
		Model:      "model",
		OpenAIPath: "chat/completions",
		Body:       []byte(`{"model":"model","stream":false,"messages":[{"role":"user","content":"hi"}]}`),
	}
}

// A channel that only speaks streaming used to answer a non-streaming chat
// request with "Non-stream chat request is currently not supported" on every
// member, burning one attempt per member and finally handing the client a 400.
// The walk now learns the channel and replays it as a forced upstream stream,
// aggregating the answer back to the non-streaming shape the client asked for.
func TestStreamOnlyChannelIsLearnedAndAggregated(t *testing.T) {
	upstream := &streamOnlyRelay{}
	service, _, _, _ := setupProxy(t, upstream)
	service.SetAdapterRegistry(adapters.NewRegistry(nil))

	result := service.ChatCompletions(context.Background(), streamOnlyRequest("stream-only-1"))
	if result.Err != nil {
		t.Fatalf("request failed: %v", result.Err)
	}
	if result.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", result.StatusCode)
	}
	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	var completion struct {
		Choices []struct {
			Message struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &completion); err != nil {
		t.Fatalf("aggregated body is not a completion: %v (%s)", err, body)
	}
	if len(completion.Choices) != 1 || completion.Choices[0].Message.Content != "hi there" {
		t.Fatalf("aggregated choices = %+v", completion.Choices)
	}
	if completion.Choices[0].Message.Role != "assistant" || completion.Choices[0].FinishReason != "stop" {
		t.Fatalf("aggregated message = %+v", completion.Choices[0])
	}
	if completion.Usage.TotalTokens != 5 {
		t.Fatalf("aggregated usage total = %d", completion.Usage.TotalTokens)
	}

	sent := upstream.sent()
	if len(sent) < 2 {
		t.Fatalf("upstream calls = %d, want the plain attempt plus a forced-stream replay", len(sent))
	}
	if bytes.Contains(sent[0], []byte(`"stream":true`)) {
		t.Fatalf("first attempt was already streaming: %s", sent[0])
	}
	if !bytes.Contains(sent[len(sent)-1], []byte(`"stream":true`)) {
		t.Fatalf("replay did not ask for a stream: %s", sent[len(sent)-1])
	}
}

// The learned mark must survive into the next request: its first attempt goes
// out as a stream, so no attempt is wasted on the rejection again.
func TestLearnedStreamOnlyChannelSkipsTheRejection(t *testing.T) {
	upstream := &streamOnlyRelay{}
	service, _, _, _ := setupProxy(t, upstream)
	service.SetAdapterRegistry(adapters.NewRegistry(nil))

	if result := service.ChatCompletions(context.Background(), streamOnlyRequest("stream-only-1")); result.Err != nil {
		t.Fatalf("warm-up request failed: %v", result.Err)
	}
	before := len(upstream.sent())

	result := service.ChatCompletions(context.Background(), streamOnlyRequest("stream-only-2"))
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("second request = %v / %d, want a 200", result.Err, result.StatusCode)
	}
	sent := upstream.sent()
	if len(sent) != before+1 {
		t.Fatalf("second request used %d upstream call(s), want exactly 1 (the learned forced stream)", len(sent)-before)
	}
	if !bytes.Contains(sent[len(sent)-1], []byte(`"stream":true`)) {
		t.Fatalf("learned channel was not replayed as a stream: %s", sent[len(sent)-1])
	}
}
