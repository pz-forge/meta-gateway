package proxy

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestRewriteStreamFlag(t *testing.T) {
	forced, ok := forceStreamRequestBody([]byte(`{"model":"m","stream":false,"messages":[]}`))
	if !ok {
		t.Fatal("valid body rejected")
	}
	var payload map[string]any
	if err := json.Unmarshal(forced, &payload); err != nil {
		t.Fatal(err)
	}
	if payload["stream"] != true {
		t.Fatalf("stream not forced: %v", payload["stream"])
	}
	options, _ := payload["stream_options"].(map[string]any)
	if options["include_usage"] != true {
		t.Fatalf("include_usage missing: %v", options)
	}

	plain, ok := forceNonStreamRequestBody([]byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true}}`))
	if !ok {
		t.Fatal("valid body rejected")
	}
	// A fresh map: json.Unmarshal merges into an existing map, so a reused
	// one would keep the stream_options key from the first case.
	var plainPayload map[string]any
	if err := json.Unmarshal(plain, &plainPayload); err != nil {
		t.Fatal(err)
	}
	if plainPayload["stream"] != false {
		t.Fatalf("stream not cleared: %v", plainPayload["stream"])
	}
	if _, has := plainPayload["stream_options"]; has {
		t.Fatal("stream_options must be dropped for non-stream requests")
	}

	// Undecodable body fails open.
	if _, ok := forceStreamRequestBody([]byte("not-json")); ok {
		t.Fatal("garbage body must fail open")
	}
}

func TestRewriteStreamFlagPreservesLargeIntegers(t *testing.T) {
	body := []byte(`{"model":"m","stream":false,"seed":9007199254740993,"tools":[{"type":"function","function":{"name":"f","parameters":{"type":"object","properties":{"id":{"type":"integer","const":1234567890123456789}}}}}],"messages":[]}`)
	forced, ok := forceStreamRequestBody(body)
	if !ok {
		t.Fatal("valid body rejected")
	}
	if !bytes.Contains(forced, []byte(`"seed":9007199254740993`)) || !bytes.Contains(forced, []byte(`"const":1234567890123456789`)) {
		t.Fatalf("large integers lost precision: %s", forced)
	}
	withOptions, ok := forceStreamRequestBody([]byte(`{"model":"m","stream":false,"stream_options":{"trace":{"id":9007199254740993}},"seed":9007199254740993}`))
	if !ok {
		t.Fatal("valid body with stream_options rejected")
	}
	if !bytes.Contains(withOptions, []byte(`"id":9007199254740993`)) || !bytes.Contains(withOptions, []byte(`"include_usage":true`)) {
		t.Fatalf("existing stream_options not preserved: %s", withOptions)
	}
	plain, ok := forceNonStreamRequestBody([]byte(`{"model":"m","stream":true,"seed":9007199254740993}`))
	if !ok {
		t.Fatal("valid body rejected for non-stream")
	}
	if !bytes.Contains(plain, []byte(`"seed":9007199254740993`)) {
		t.Fatalf("large integer lost precision on non-stream: %s", plain)
	}
}

const sampleStream = "data: {\"id\":\"c1\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"},\"finish_reason\":null}]}\n\n" +
	"data: {\"id\":\"c1\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hel\"},\"finish_reason\":null}]}\n\n" +
	"data: {\"id\":\"c1\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"lo\"},\"finish_reason\":null}]}\n\n" +
	"data: {\"id\":\"c1\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"f\",\"arguments\":\"{\\\"a\\\":\"}}]}}]}\n\n" +
	"data: {\"id\":\"c1\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"1}\"}}]}}]}\n\n" +
	"data: {\"id\":\"c1\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":7,\"total_tokens\":10}}\n\n" +
	"data: [DONE]\n\n"

func TestAggregateChatStream(t *testing.T) {
	raw, err := aggregateChatStream(strings.NewReader(sampleStream))
	if err != nil {
		t.Fatal(err)
	}
	var completion struct {
		ID      string `json:"id"`
		Object  string `json:"object"`
		Choices []struct {
			Message struct {
				Role      string `json:"role"`
				Content   string `json:"content"`
				ToolCalls []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
			FinishReason any `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &completion); err != nil {
		t.Fatal(err)
	}
	if completion.ID != "c1" || completion.Object != "chat.completion" {
		t.Fatalf("header=%+v", completion)
	}
	msg := completion.Choices[0].Message
	if msg.Content != "Hello" {
		t.Fatalf("content=%q", msg.Content)
	}
	if msg.Role != "assistant" {
		t.Fatalf("role=%q", msg.Role)
	}
	if len(msg.ToolCalls) != 1 || msg.ToolCalls[0].Function.Arguments != `{"a":1}` || msg.ToolCalls[0].Function.Name != "f" {
		t.Fatalf("tool_calls=%+v", msg.ToolCalls)
	}
	if completion.Choices[0].FinishReason != "tool_calls" {
		t.Fatalf("finish_reason=%v", completion.Choices[0].FinishReason)
	}
	if completion.Usage.TotalTokens != 10 {
		t.Fatalf("usage=%+v", completion.Usage)
	}
}

func TestAggregateChatStreamCRLF(t *testing.T) {
	crlf := strings.ReplaceAll("data: {\"id\":\"x\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\r\n\r\ndata: [DONE]\r\n\r\n", "\n", "\r\n")
	raw, err := aggregateChatStream(strings.NewReader(crlf))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(`"content":"ok"`)) {
		t.Fatalf("content missing: %s", raw)
	}
}

func TestAggregateChatStreamRefusal(t *testing.T) {
	stream := "data: {\"id\":\"c2\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"refusal\":\"I can't \"}}]}\n\n" +
		"data: {\"id\":\"c2\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"refusal\":\"help.\"},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: [DONE]\n\n"
	raw, err := aggregateChatStream(strings.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	var completion struct {
		Choices []struct {
			Message struct {
				Content any    `json:"content"`
				Refusal string `json:"refusal"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &completion); err != nil {
		t.Fatalf("decode: %v\n%s", err, raw)
	}
	if len(completion.Choices) != 1 || completion.Choices[0].Message.Refusal != "I can't help." {
		t.Fatalf("refusal missing: %s", raw)
	}
	if completion.Choices[0].Message.Content != nil {
		t.Fatalf("refusal-only stream should leave content null: %s", raw)
	}
}

func TestSynthesizeStreamFromCompletion(t *testing.T) {
	completion := []byte(`{"id":"c9","created":7,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"all at once"},"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":2,"total_tokens":3}}`)
	raw, err := synthesizeStreamFromCompletion(completion)
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	// Frames are map-marshaled (alphabetical keys); parse instead of matching
	// substrings so the assertion survives key ordering.
	frames := strings.Split(strings.TrimSuffix(text, "data: [DONE]\n\n"), "\n\n")
	if len(frames) != 3 {
		t.Fatalf("frame count=%d: %s", len(frames), text)
	}
	var first, final struct {
		Object  string `json:"object"`
		Choices []struct {
			Delta struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"delta"`
			FinishReason any `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(frames[0], "data: ")), &first); err != nil {
		t.Fatal(err)
	}
	if first.Object != "chat.completion.chunk" || first.Choices[0].Delta.Content != "all at once" || first.Choices[0].Delta.Role != "assistant" {
		t.Fatalf("content frame=%+v", first)
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(frames[1], "data: ")), &final); err != nil {
		t.Fatal(err)
	}
	if final.Choices[0].FinishReason != "stop" || final.Usage.TotalTokens != 3 {
		t.Fatalf("finish frame=%+v", final)
	}
}

// TestAggregateChatStreamReusedToolIndex covers upstreams that reuse index 0
// (or omit the index) for parallel tool calls: the aggregated message must
// keep two separate tool calls rather than concatenating both argument
// streams on the first one.
func TestAggregateChatStreamReusedToolIndex(t *testing.T) {
	stream := "data: {\"id\":\"c3\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\"call_a\",\"type\":\"function\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\\\"a\\\"}\"}}]}}]}\n\n" +
		"data: {\"id\":\"c3\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_b\",\"type\":\"function\",\"function\":{\"name\":\"grep\",\"arguments\":\"{\\\"q\\\":\\\"\"}}]}}]}\n\n" +
		"data: {\"id\":\"c3\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"x\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n" +
		"data: [DONE]\n\n"
	raw, err := aggregateChatStream(strings.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	var completion struct {
		Choices []struct {
			Message struct {
				ToolCalls []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &completion); err != nil {
		t.Fatalf("decode: %v\n%s", err, raw)
	}
	calls := completion.Choices[0].Message.ToolCalls
	if len(calls) != 2 {
		t.Fatalf("tool calls = %d, want 2: %s", len(calls), raw)
	}
	if calls[0].ID != "call_a" || calls[0].Function.Name != "read" || calls[0].Function.Arguments != `{"path":"a"}` {
		t.Fatalf("tool call 0 wrong: %+v", calls[0])
	}
	if calls[1].ID != "call_b" || calls[1].Function.Name != "grep" || calls[1].Function.Arguments != `{"q":"x"}` {
		t.Fatalf("tool call 1 wrong: %+v", calls[1])
	}
}

// TestSynthesizeStreamFromCompletionToolCalls verifies that a non-streaming
// completion with parallel tool_calls produces stream frames that OpenAI SDKs
// can accumulate: each tool call carries its array position as "index" and the
// final frame preserves finish_reason instead of hardcoding "stop".
func TestSynthesizeStreamFromCompletionToolCalls(t *testing.T) {
	completion := []byte(`{"id":"c10","created":8,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_a","type":"function","function":{"name":"read","arguments":"{\"path\":\"a\"}"}},{"id":"call_b","type":"function","function":{"name":"grep","arguments":"{\"q\":\"x\"}"}}]},"finish_reason":"tool_calls"}]}`)
	raw, err := synthesizeStreamFromCompletion(completion)
	if err != nil {
		t.Fatal(err)
	}
	frames := strings.Split(strings.TrimSuffix(string(raw), "data: [DONE]\n\n"), "\n\n")
	if len(frames) < 2 {
		t.Fatalf("frame count=%d: %s", len(frames), raw)
	}
	var first, final struct {
		Choices []struct {
			Delta struct {
				ToolCalls []struct {
					Index    *int   `json:"index"`
					ID       string `json:"id"`
					Function struct {
						Name string `json:"name"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"delta"`
			FinishReason any `json:"finish_reason"`
		} `json:"choices"`
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(frames[0], "data: ")), &first); err != nil {
		t.Fatal(err)
	}
	calls := first.Choices[0].Delta.ToolCalls
	if len(calls) != 2 || calls[0].Index == nil || *calls[0].Index != 0 || calls[1].Index == nil || *calls[1].Index != 1 {
		t.Fatalf("tool call indexes wrong: %+v", calls)
	}
	if calls[0].ID != "call_a" || calls[1].Function.Name != "grep" {
		t.Fatalf("tool call payload wrong: %+v", calls)
	}
	if err := json.Unmarshal([]byte(strings.TrimPrefix(frames[1], "data: ")), &final); err != nil {
		t.Fatal(err)
	}
	if final.Choices[0].FinishReason != "tool_calls" {
		t.Fatalf("finish_reason = %v, want tool_calls", final.Choices[0].FinishReason)
	}
}
