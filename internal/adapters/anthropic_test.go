package adapters_test

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
)

func TestJoinAnthropicPath(t *testing.T) {
	got, err := adapters.JoinAnthropicPath("https://api.anthropic.com", "messages")
	if err != nil {
		t.Fatal(err)
	}
	if got != "https://api.anthropic.com/v1/messages" {
		t.Fatalf("got %s", got)
	}
	got, err = adapters.JoinAnthropicPath("https://api.anthropic.com/v1", "models")
	if err != nil || got != "https://api.anthropic.com/v1/models" {
		t.Fatalf("got %s err=%v", got, err)
	}
}

func TestIsAnthropicFamily(t *testing.T) {
	if !adapters.IsAnthropicFamily("anthropic", "") {
		t.Fatal("expected anthropic family")
	}
	if !adapters.IsAnthropicFamily("claude-official", "") {
		t.Fatal("expected claude-official family")
	}
	if adapters.IsAnthropicFamily("openai-compatible", "") {
		t.Fatal("openai should not be anthropic")
	}
}

func TestChatToAnthropicMessages(t *testing.T) {
	body := []byte(`{
		"model":"claude-3-5-sonnet-latest",
		"messages":[
			{"role":"system","content":"be brief"},
			{"role":"user","content":"hi"}
		],
		"max_tokens":128,
		"stream":false
	}`)
	out, err := adapters.ChatToAnthropicMessages(body)
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatal(err)
	}
	if parsed["model"] != "claude-3-5-sonnet-latest" {
		t.Fatalf("model=%v", parsed["model"])
	}
	if parsed["system"] != "be brief" {
		t.Fatalf("system=%v", parsed["system"])
	}
	if parsed["max_tokens"].(float64) != 128 {
		t.Fatalf("max_tokens=%v", parsed["max_tokens"])
	}
	messages, _ := parsed["messages"].([]any)
	if len(messages) != 1 {
		t.Fatalf("messages=%v", messages)
	}
}

func TestAnthropicForwardAdapterPreservesNativeMessages(t *testing.T) {
	body := []byte(`{"id":"msg_1","type":"message","usage":{"input_tokens":3,"output_tokens":1}}`)
	adapter := adapters.AnthropicForwardAdapter{}
	converted, err := adapter.TransformResponse("messages", body)
	if err != nil {
		t.Fatal(err)
	}
	if string(converted) != string(body) {
		t.Fatalf("native response changed: got %s", converted)
	}

	stream, err := adapter.WrapStream("messages", io.NopCloser(strings.NewReader("event: message_start\n\ndata: {}\n\n")))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	streamBody, err := io.ReadAll(stream)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(streamBody), "event: message_start") {
		t.Fatalf("native stream changed: %s", streamBody)
	}
}

func TestAnthropicMessagesToChat(t *testing.T) {
	body := []byte(`{
		"id":"msg_1",
		"type":"message",
		"role":"assistant",
		"model":"claude-3-5-sonnet-latest",
		"content":[{"type":"text","text":"hello"}],
		"stop_reason":"end_turn",
		"usage":{"input_tokens":3,"output_tokens":1}
	}`)
	out, err := adapters.AnthropicMessagesToChat(body)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"object":"chat.completion"`) {
		t.Fatalf("body=%s", out)
	}
	if !strings.Contains(string(out), `"hello"`) {
		t.Fatalf("missing text: %s", out)
	}
}

func TestAnthropicMessagesToChatKeepsThinkingAsReasoningContent(t *testing.T) {
	body := []byte(`{
		"id":"msg_2",
		"type":"message",
		"role":"assistant",
		"model":"claude-3-7-sonnet",
		"content":[
			{"type":"thinking","thinking":"check the file first","signature":"sig"},
			{"type":"redacted_thinking","data":"opaque"},
			{"type":"text","text":"done"}
		],
		"stop_reason":"end_turn",
		"usage":{"input_tokens":3,"output_tokens":1}
	}`)
	out, err := adapters.AnthropicMessagesToChat(body)
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Choices []struct {
			Message struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(out, &decoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.Choices) != 1 {
		t.Fatalf("choices=%s", out)
	}
	msg := decoded.Choices[0].Message
	if msg.ReasoningContent != "check the file first" {
		t.Fatalf("reasoning_content=%q out=%s", msg.ReasoningContent, out)
	}
	if msg.Content != "done" {
		t.Fatalf("content=%q", msg.Content)
	}
	if strings.Contains(string(out), "opaque") {
		t.Fatalf("redacted_thinking leaked: %s", out)
	}
}

func TestChatToAnthropicMessagesHonorsMaxCompletionTokens(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
		want float64
	}{
		{
			name: "max_completion_tokens",
			body: `{"model":"claude-3-5-sonnet-latest","messages":[{"role":"user","content":"hi"}],"max_completion_tokens":16384}`,
			want: 16384,
		},
		{
			name: "max_output_tokens",
			body: `{"model":"claude-3-5-sonnet-latest","messages":[{"role":"user","content":"hi"}],"max_output_tokens":2048}`,
			want: 2048,
		},
		{
			name: "max_tokens wins over aliases",
			body: `{"model":"claude-3-5-sonnet-latest","messages":[{"role":"user","content":"hi"}],"max_tokens":512,"max_completion_tokens":16384}`,
			want: 512,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := adapters.ChatToAnthropicMessages([]byte(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			var parsed map[string]any
			if err := json.Unmarshal(out, &parsed); err != nil {
				t.Fatal(err)
			}
			if parsed["max_tokens"] != tc.want {
				t.Fatalf("max_tokens=%v want %v out=%s", parsed["max_tokens"], tc.want, out)
			}
			if _, leaked := parsed["max_completion_tokens"]; leaked {
				t.Fatalf("max_completion_tokens leaked to Anthropic body: %s", out)
			}
		})
	}
}

func TestChatToAnthropicMessagesForwardsImages(t *testing.T) {
	body := []byte(`{
		"model":"claude-3-5-sonnet-latest",
		"messages":[
			{"role":"user","content":[
				{"type":"text","text":"what is this?"},
				{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}},
				{"type":"image_url","image_url":{"url":"https://example.com/cat.jpg"}}
			]},
			{"role":"assistant","content":"","tool_calls":[{"id":"toolu_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]},
			{"role":"tool","tool_call_id":"toolu_1","content":[
				{"type":"text","text":"result"},
				{"type":"image_url","image_url":{"url":"data:image/jpeg;base64,BBBB"}}
			]}
		],
		"max_tokens":256
	}`)
	out, err := adapters.ChatToAnthropicMessages(body)
	if err != nil {
		t.Fatal(err)
	}
	var parsed struct {
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatal(err)
	}
	if len(parsed.Messages) != 3 {
		t.Fatalf("messages=%s", out)
	}
	var blocks []struct {
		Type   string `json:"type"`
		Text   string `json:"text"`
		Source struct {
			Type      string `json:"type"`
			MediaType string `json:"media_type"`
			Data      string `json:"data"`
			URL       string `json:"url"`
		} `json:"source"`
	}
	if err := json.Unmarshal(parsed.Messages[0].Content, &blocks); err != nil {
		t.Fatalf("user content not blocks: %v (%s)", err, parsed.Messages[0].Content)
	}
	if len(blocks) != 3 {
		t.Fatalf("want text + 2 images, got %+v", blocks)
	}
	if blocks[0].Type != "text" || blocks[0].Text != "what is this?" {
		t.Fatalf("text block wrong: %+v", blocks[0])
	}
	if blocks[1].Type != "image" || blocks[1].Source.Type != "base64" || blocks[1].Source.MediaType != "image/png" || blocks[1].Source.Data != "AAAA" {
		t.Fatalf("data URL image block wrong: %+v", blocks[1])
	}
	if blocks[2].Type != "image" || blocks[2].Source.Type != "url" || blocks[2].Source.URL != "https://example.com/cat.jpg" {
		t.Fatalf("url image block wrong: %+v", blocks[2])
	}
	var toolContent []struct {
		Type      string          `json:"type"`
		ToolUseID string          `json:"tool_use_id"`
		Content   json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(parsed.Messages[2].Content, &toolContent); err != nil {
		t.Fatalf("tool result content not blocks: %v (%s)", err, parsed.Messages[2].Content)
	}
	if len(toolContent) != 1 || toolContent[0].Type != "tool_result" || toolContent[0].ToolUseID != "toolu_1" {
		t.Fatalf("tool_result wrong: %+v", toolContent)
	}
	var resultBlocks []struct {
		Type   string `json:"type"`
		Text   string `json:"text"`
		Source struct {
			Type      string `json:"type"`
			MediaType string `json:"media_type"`
			Data      string `json:"data"`
		} `json:"source"`
	}
	if err := json.Unmarshal(toolContent[0].Content, &resultBlocks); err != nil {
		t.Fatalf("tool_result content should be blocks with image: %v (%s)", err, toolContent[0].Content)
	}
	if len(resultBlocks) != 2 || resultBlocks[0].Type != "text" || resultBlocks[0].Text != "result" ||
		resultBlocks[1].Type != "image" || resultBlocks[1].Source.Data != "BBBB" {
		t.Fatalf("tool_result blocks wrong: %+v", resultBlocks)
	}
}

func TestChatToAnthropicMessagesForwardsStrictToolField(t *testing.T) {
	body := []byte(`{
		"model":"claude-sonnet-4-5",
		"messages":[{"role":"user","content":"hi"}],
		"tools":[
			{"type":"function","function":{"name":"get_weather","description":"d","parameters":{"type":"object","properties":{"city":{"type":"string"}}},"strict":true}},
			{"type":"function","function":{"name":"plain","parameters":{"type":"object"},"strict":false}},
			{"type":"function","function":{"name":"defaulted","parameters":{"type":"object"}}}
		]
	}`)
	out, err := adapters.ChatToAnthropicMessages(body)
	if err != nil {
		t.Fatal(err)
	}
	var parsed struct {
		Tools []struct {
			Name   string `json:"name"`
			Strict *bool  `json:"strict"`
		} `json:"tools"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatal(err)
	}
	if len(parsed.Tools) != 3 {
		t.Fatalf("tools=%s", out)
	}
	if parsed.Tools[0].Name != "get_weather" || parsed.Tools[0].Strict == nil || !*parsed.Tools[0].Strict {
		t.Fatalf("strict=true not forwarded: %s", out)
	}
	if parsed.Tools[1].Strict == nil || *parsed.Tools[1].Strict {
		t.Fatalf("strict=false not forwarded: %s", out)
	}
	if parsed.Tools[2].Strict != nil {
		t.Fatalf("omitted strict should stay omitted: %s", out)
	}
}

func TestChatToAnthropicMessagesTranslatesParallelToolCalls(t *testing.T) {
	tools := `"tools":[{"type":"function","function":{"name":"get_weather","parameters":{"type":"object"}}}]`
	cases := []struct {
		name        string
		extra       string
		wantChoice  bool
		wantDisable bool
	}{
		{"false without choice", `"parallel_tool_calls":false`, true, true},
		{"false with auto", `"parallel_tool_calls":false,"tool_choice":"auto"`, true, true},
		{"false with none", `"parallel_tool_calls":false,"tool_choice":"none"`, true, false},
		{"true", `"parallel_tool_calls":true`, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(`{"model":"claude-sonnet-4-5","messages":[{"role":"user","content":"hi"}],` + tools + `,` + tc.extra + `}`)
			out, err := adapters.ChatToAnthropicMessages(body)
			if err != nil {
				t.Fatal(err)
			}
			var parsed struct {
				ToolChoice map[string]any `json:"tool_choice"`
			}
			if err := json.Unmarshal(out, &parsed); err != nil {
				t.Fatal(err)
			}
			if !tc.wantChoice {
				if parsed.ToolChoice != nil {
					t.Fatalf("unexpected tool_choice: %s", out)
				}
				return
			}
			if parsed.ToolChoice == nil {
				t.Fatalf("missing tool_choice: %s", out)
			}
			disable, _ := parsed.ToolChoice["disable_parallel_tool_use"].(bool)
			if disable != tc.wantDisable {
				t.Fatalf("disable_parallel_tool_use=%v want %v: %s", disable, tc.wantDisable, out)
			}
		})
	}
}
