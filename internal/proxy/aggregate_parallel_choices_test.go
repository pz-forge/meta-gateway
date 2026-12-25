package proxy

import (
	"encoding/json"
	"strings"
	"testing"
)

// A forced-stream channel answering n > 1 carries one delta series per choice.
// Folding every choice into a single message interleaved their text and glued
// their tool-call arguments together, so the non-stream client got one bogus
// choice instead of two correct ones.
func TestAggregateChatStreamKeepsParallelChoices(t *testing.T) {
	stream := strings.Join([]string{
		`data: {"id":"c2","created":2,"model":"m","choices":[{"index":0,"delta":{"role":"assistant"},"finish_reason":null}]}`,
		"",
		`data: {"id":"c2","created":2,"model":"m","choices":[{"index":1,"delta":{"role":"assistant"},"finish_reason":null}]}`,
		"",
		`data: {"id":"c2","created":2,"model":"m","choices":[{"index":0,"delta":{"content":"first"},"finish_reason":null}]}`,
		"",
		`data: {"id":"c2","created":2,"model":"m","choices":[{"index":1,"delta":{"content":"second"},"finish_reason":null}]}`,
		"",
		`data: {"id":"c2","created":2,"model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"fa","arguments":"{\"a\":1}"}}]},"finish_reason":null}]}`,
		"",
		`data: {"id":"c2","created":2,"model":"m","choices":[{"index":1,"delta":{"tool_calls":[{"index":0,"id":"call_b","type":"function","function":{"name":"fb","arguments":"{\"b\":2}"}}]},"finish_reason":null}]}`,
		"",
		`data: {"id":"c2","created":2,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
		"",
		`data: {"id":"c2","created":2,"model":"m","choices":[{"index":1,"delta":{},"finish_reason":"length"}],"usage":{"prompt_tokens":4,"completion_tokens":6,"total_tokens":10}}`,
		"",
		"data: [DONE]",
		"",
		"",
	}, "\n")

	raw, err := aggregateChatStream(strings.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	var completion struct {
		Choices []struct {
			Index   int `json:"index"`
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
	if len(completion.Choices) != 2 {
		t.Fatalf("choices = %d, want 2", len(completion.Choices))
	}
	first, second := completion.Choices[0], completion.Choices[1]
	if first.Index != 0 || second.Index != 1 {
		t.Fatalf("choice indexes = %d,%d", first.Index, second.Index)
	}
	if first.Message.Content != "first" || second.Message.Content != "second" {
		t.Fatalf("contents = %q,%q", first.Message.Content, second.Message.Content)
	}
	if first.FinishReason != "tool_calls" || second.FinishReason != "length" {
		t.Fatalf("finish reasons = %v,%v", first.FinishReason, second.FinishReason)
	}
	if len(first.Message.ToolCalls) != 1 || len(second.Message.ToolCalls) != 1 {
		t.Fatalf("tool calls = %d,%d", len(first.Message.ToolCalls), len(second.Message.ToolCalls))
	}
	if first.Message.ToolCalls[0].Function.Arguments != `{"a":1}` || first.Message.ToolCalls[0].ID != "call_a" {
		t.Fatalf("first tool call = %+v", first.Message.ToolCalls[0])
	}
	if second.Message.ToolCalls[0].Function.Arguments != `{"b":2}` || second.Message.ToolCalls[0].ID != "call_b" {
		t.Fatalf("second tool call = %+v", second.Message.ToolCalls[0])
	}
	if completion.Usage.TotalTokens != 10 {
		t.Fatalf("usage total = %d", completion.Usage.TotalTokens)
	}
}
