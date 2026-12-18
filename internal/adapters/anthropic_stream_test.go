package adapters_test

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
)

func TestAnthropicToOpenAIStream(t *testing.T) {
	anthropicSSE := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_x","type":"message","role":"assistant","model":"claude-3-5","content":[]}}`,
		"",
		"event: content_block_delta",
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hel"}}`,
		"",
		"event: content_block_delta",
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"lo"}}`,
		"",
		"event: message_delta",
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"input_tokens":3,"output_tokens":2}}`,
		"",
		"event: message_stop",
		`data: {"type":"message_stop"}`,
		"",
	}, "\n")

	stream := adapters.NewAnthropicToOpenAIStream(io.NopCloser(strings.NewReader(anthropicSSE)))
	out, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	text := string(out)
	if !strings.Contains(text, `"object":"chat.completion.chunk"`) {
		t.Fatalf("missing chunk object: %s", text)
	}
	if !strings.Contains(text, `"content":"Hel"`) && !strings.Contains(text, `"content":"Hello"`) {
		// role+first content may be combined or split
		if !strings.Contains(text, "Hel") || !strings.Contains(text, "lo") {
			t.Fatalf("missing content deltas: %s", text)
		}
	}
	if !strings.Contains(text, "data: [DONE]") {
		t.Fatalf("missing DONE: %s", text)
	}
	if !strings.Contains(text, `"finish_reason":"stop"`) {
		t.Fatalf("missing finish: %s", text)
	}
}

func TestAnthropicToOpenAIStreamMergesSplitUsage(t *testing.T) {
	anthropicSSE := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_split","type":"message","role":"assistant","model":"claude-3-5","content":[],"usage":{"input_tokens":50}}}`,
		"",
		"event: message_delta",
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":20}}`,
		"",
		"event: message_stop",
		`data: {"type":"message_stop"}`,
		"",
	}, "\n")
	stream := adapters.NewAnthropicToOpenAIStream(io.NopCloser(strings.NewReader(anthropicSSE)))
	out, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	if !strings.Contains(text, `"prompt_tokens":50`) || !strings.Contains(text, `"completion_tokens":20`) {
		t.Fatalf("split usage was not preserved: %s", text)
	}
}

func TestAnthropicToOpenAIStreamCacheUsage(t *testing.T) {
	// message_delta usage carries Anthropic cache accounting; the converter must
	// pass it through as internal pipeline aliases so downstream metering can
	// record cache reads/creations.
	anthropicSSE := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_c","type":"message","role":"assistant","model":"claude-3-5","content":[]}}`,
		"",
		"event: message_delta",
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"input_tokens":50,"output_tokens":20,"cache_read_input_tokens":12,"cache_creation_input_tokens":8}}`,
		"",
		"event: message_stop",
		`data: {"type":"message_stop"}`,
		"",
	}, "\n")

	stream := adapters.NewAnthropicToOpenAIStream(io.NopCloser(strings.NewReader(anthropicSSE)))
	out, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	text := string(out)
	if !strings.Contains(text, `"prompt_tokens":50`) || !strings.Contains(text, `"completion_tokens":20`) {
		t.Fatalf("missing base usage: %s", text)
	}
	if !strings.Contains(text, `"cache_read_tokens":12`) {
		t.Fatalf("missing cache_read passthrough: %s", text)
	}
	if !strings.Contains(text, `"cache_creation_tokens":8`) {
		t.Fatalf("missing cache_creation passthrough: %s", text)
	}
}

func TestAnthropicToOpenAIStreamFinalUsageInheritsMessageStart(t *testing.T) {
	// Anthropic announces input/cache usage on message_start and sends only
	// output_tokens on message_delta. The terminal OpenAI chunk must still
	// report the full prompt side (and total_tokens) to the client instead of
	// prompt_tokens:0.
	anthropicSSE := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_inherit","type":"message","role":"assistant","model":"claude-3-5","content":[],"usage":{"input_tokens":50,"cache_read_input_tokens":12,"cache_creation_input_tokens":8}}}`,
		"",
		"event: content_block_delta",
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}`,
		"",
		"event: message_delta",
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":20}}`,
		"",
		"event: message_stop",
		`data: {"type":"message_stop"}`,
		"",
	}, "\n")
	stream := adapters.NewAnthropicToOpenAIStream(io.NopCloser(strings.NewReader(anthropicSSE)))
	out, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	var final map[string]any
	for _, line := range strings.Split(string(out), "\n") {
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		payload := strings.TrimPrefix(line, "data: ")
		if payload == "[DONE]" {
			continue
		}
		var chunk map[string]any
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			t.Fatalf("bad chunk %q: %v", payload, err)
		}
		if usage, ok := chunk["usage"].(map[string]any); ok && usage["completion_tokens"] == float64(20) {
			final = usage
		}
	}
	if final == nil {
		t.Fatalf("terminal usage chunk not found: %s", string(out))
	}
	if final["prompt_tokens"] != float64(50) {
		t.Fatalf("terminal prompt_tokens = %v, want 50", final["prompt_tokens"])
	}
	if final["completion_tokens"] != float64(20) {
		t.Fatalf("terminal completion_tokens = %v, want 20", final["completion_tokens"])
	}
	if final["total_tokens"] != float64(70) {
		t.Fatalf("terminal total_tokens = %v, want 70", final["total_tokens"])
	}
	if final["cache_read_tokens"] != float64(12) || final["cache_creation_tokens"] != float64(8) {
		t.Fatalf("terminal cache accounting not inherited: %v", final)
	}
}

func TestAnthropicToOpenAIStreamTruncatedOmitsDone(t *testing.T) {
	// EOF without stop_reason/message_stop is a truncated stream. Emitting
	// [DONE] here made the gateway classify the request as completed and the
	// client never retried the cut-off answer.
	anthropicSSE := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_t","type":"message","role":"assistant","model":"claude-3-5","content":[]}}`,
		"",
		"event: content_block_delta",
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial"}}`,
		"",
	}, "\n")
	stream := adapters.NewAnthropicToOpenAIStream(io.NopCloser(strings.NewReader(anthropicSSE)))
	out, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	if !strings.Contains(text, `"content":"partial"`) {
		t.Fatalf("missing partial content: %s", text)
	}
	if strings.Contains(text, "[DONE]") {
		t.Fatalf("truncated stream must not emit [DONE]: %s", text)
	}
}

func TestAnthropicToOpenAIStreamErrorEventBecomesOpenAIError(t *testing.T) {
	anthropicSSE := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_e","type":"message","role":"assistant","model":"claude-3-5","content":[]}}`,
		"",
		"event: content_block_delta",
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"half"}}`,
		"",
		"event: error",
		`data: {"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`,
		"",
		"event: message_stop",
		`data: {"type":"message_stop"}`,
		"",
	}, "\n")
	stream := adapters.NewAnthropicToOpenAIStream(io.NopCloser(strings.NewReader(anthropicSSE)))
	out, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	if !strings.Contains(text, `"message":"Overloaded"`) || !strings.Contains(text, `"code":"overloaded_error"`) {
		t.Fatalf("missing translated error frame: %s", text)
	}
	if !strings.Contains(text, `"status":502`) {
		t.Fatalf("missing retryable status: %s", text)
	}
	if strings.Contains(text, "[DONE]") || strings.Contains(text, `"finish_reason":"stop"`) {
		t.Fatalf("error event must not end as a completed stream: %s", text)
	}
}

func TestAnthropicToOpenAIStreamThinkingBecomesReasoningContent(t *testing.T) {
	anthropicSSE := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_r","type":"message","role":"assistant","model":"claude-3-7","content":[]}}`,
		"",
		"event: content_block_start",
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}`,
		"",
		"event: content_block_delta",
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"Let me think"}}`,
		"",
		"event: content_block_delta",
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig"}}`,
		"",
		"event: content_block_stop",
		`data: {"type":"content_block_stop","index":0}`,
		"",
		"event: content_block_delta",
		`data: {"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"answer"}}`,
		"",
		"event: message_delta",
		`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}`,
		"",
		"event: message_stop",
		`data: {"type":"message_stop"}`,
		"",
	}, "\n")
	stream := adapters.NewAnthropicToOpenAIStream(io.NopCloser(strings.NewReader(anthropicSSE)))
	out, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	if !strings.Contains(text, `"reasoning_content":"Let me think"`) {
		t.Fatalf("thinking delta was not mapped to reasoning_content: %s", text)
	}
	if strings.Contains(text, "signature") || strings.Contains(text, "sig") {
		t.Fatalf("signature delta leaked into chunks: %s", text)
	}
	if !strings.Contains(text, `"content":"answer"`) {
		t.Fatalf("text after thinking was lost: %s", text)
	}
}

func TestAnthropicToOpenAIStreamRefusalMapsToContentFilter(t *testing.T) {
	anthropicSSE := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_rf","type":"message","role":"assistant","model":"claude-3-5","content":[]}}`,
		"",
		"event: message_delta",
		`data: {"type":"message_delta","delta":{"stop_reason":"refusal"},"usage":{"output_tokens":1}}`,
		"",
		"event: message_stop",
		`data: {"type":"message_stop"}`,
		"",
	}, "\n")
	stream := adapters.NewAnthropicToOpenAIStream(io.NopCloser(strings.NewReader(anthropicSSE)))
	out, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"finish_reason":"content_filter"`) {
		t.Fatalf("refusal should map to content_filter: %s", out)
	}
}

func TestAnthropicToOpenAIStreamForwardsInitialToolInput(t *testing.T) {
	// Some Anthropic-compatible upstreams put the whole tool input in
	// content_block_start instead of streaming input_json_delta frames.
	anthropicSSE := strings.Join([]string{
		"event: message_start",
		`data: {"type":"message_start","message":{"id":"msg_tool","type":"message","role":"assistant","model":"claude-3-5","content":[]}}`,
		"",
		"event: content_block_start",
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"lookup","input":{"q":"abc"}}}`,
		"",
		"event: content_block_stop",
		`data: {"type":"content_block_stop","index":0}`,
		"",
		"event: message_delta",
		`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"input_tokens":3,"output_tokens":2}}`,
		"",
		"event: message_stop",
		`data: {"type":"message_stop"}`,
		"",
	}, "\n")
	stream := adapters.NewAnthropicToOpenAIStream(io.NopCloser(strings.NewReader(anthropicSSE)))
	out, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.Close()
	if !strings.Contains(string(out), `"arguments":"{\"q\":\"abc\"}"`) {
		t.Fatalf("initial tool input lost: %s", out)
	}
}
