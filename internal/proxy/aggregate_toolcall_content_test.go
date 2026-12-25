package proxy

import (
	"encoding/json"
	"strings"
	"testing"
)

// A forced upstream stream that answers with tool calls only has no text. The
// non-streaming chat schema says content is null in that case (the refusal
// branch of the same aggregation already wrote null); leaving "" makes typed
// clients take the "there is text" path on an empty string.

func TestAggregateChatStreamNullsContentForToolCallOnlyAnswers(t *testing.T) {
	body := `data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{\"q\":"}}]},"finish_reason":null}]}

data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"x\"}"}}]},"finish_reason":null}]}

data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":4,"completion_tokens":6,"total_tokens":10}}

data: [DONE]

`
	out, err := aggregateChatStream(strings.NewReader(body))
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	var parsed struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content   *string `json:"content"`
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
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("decode: %v %s", err, out)
	}
	if len(parsed.Choices) != 1 {
		t.Fatalf("choices = %d, want 1 (%s)", len(parsed.Choices), out)
	}
	choice := parsed.Choices[0]
	if choice.Message.Content != nil {
		t.Fatalf("content = %q, want null for a tool-call-only answer", *choice.Message.Content)
	}
	if len(choice.Message.ToolCalls) != 1 {
		t.Fatalf("tool_calls = %d, want 1 (%s)", len(choice.Message.ToolCalls), out)
	}
	if got := choice.Message.ToolCalls[0].Function.Arguments; got != `{"q":"x"}` {
		t.Fatalf("arguments = %s, want the joined payload", got)
	}
	if choice.FinishReason != "tool_calls" {
		t.Fatalf("finish_reason = %s", choice.FinishReason)
	}
}

// Text next to tool calls must survive: content stays a string.
func TestAggregateChatStreamKeepsTextBesideToolCalls(t *testing.T) {
	body := `data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{"role":"assistant","content":"let me check"},"finish_reason":null}]}

data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":null}]}

data: {"id":"c1","created":1,"model":"model","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}

data: [DONE]

`
	out, err := aggregateChatStream(strings.NewReader(body))
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	var parsed struct {
		Choices []struct {
			Message struct {
				Content   *string `json:"content"`
				ToolCalls []any   `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("decode: %v %s", err, out)
	}
	if len(parsed.Choices) != 1 || parsed.Choices[0].Message.Content == nil {
		t.Fatalf("body = %s, want a content string", out)
	}
	if *parsed.Choices[0].Message.Content != "let me check" {
		t.Fatalf("content = %q", *parsed.Choices[0].Message.Content)
	}
	if len(parsed.Choices[0].Message.ToolCalls) != 1 {
		t.Fatalf("body = %s, want the tool call kept", out)
	}
}
