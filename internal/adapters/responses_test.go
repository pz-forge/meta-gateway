package adapters

import (
	"encoding/json"
	"io"
	"strings"
	"testing"
)

func TestResponsesToChatBasic(t *testing.T) {
	body := []byte(`{
		"model":"gpt-4o",
		"instructions":"You are a helpful assistant.",
		"input":[
			{"type":"message","role":"user","content":[{"type":"input_text","text":"hi"}]},
			{"type":"message","role":"assistant","content":[{"type":"output_text","text":"hello!"}]}
		],
		"stream":true,
		"max_output_tokens":1200,
		"temperature":0.7,
		"tools":[{"type":"function","name":"lookup","description":"look things up","parameters":{"type":"object"}}],
		"tool_choice":"auto",
		"text":{"format":{"type":"json_object"}}
	}`)
	converted, err := ResponsesToChat(body)
	if err != nil {
		t.Fatalf("ResponsesToChat: %v", err)
	}
	var chat struct {
		Model    string `json:"model"`
		Stream   bool   `json:"stream"`
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
		MaxTokens   int      `json:"max_tokens"`
		Temperature *float64 `json:"temperature"`
		Tools       []struct {
			Type     string `json:"type"`
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		} `json:"tools"`
		ToolChoice     string `json:"tool_choice"`
		ResponseFormat struct {
			Type string `json:"type"`
		} `json:"response_format"`
		StreamOptions struct {
			IncludeUsage bool `json:"include_usage"`
		} `json:"stream_options"`
	}
	if err := json.Unmarshal(converted, &chat); err != nil {
		t.Fatalf("converted chat body not JSON: %v (%s)", err, converted)
	}
	if chat.Model != "gpt-4o" || !chat.Stream || len(chat.Messages) != 3 {
		t.Fatalf("unexpected chat: %+v", chat)
	}
	if chat.Messages[0].Role != "system" || chat.Messages[0].Content != "You are a helpful assistant." {
		t.Fatalf("instructions not mapped to system: %+v", chat.Messages[0])
	}
	if chat.Messages[1].Role != "user" || chat.Messages[1].Content != "hi" {
		t.Fatalf("user message wrong: %+v", chat.Messages[1])
	}
	if chat.Messages[2].Role != "assistant" || chat.Messages[2].Content != "hello!" {
		t.Fatalf("assistant message wrong: %+v", chat.Messages[2])
	}
	if chat.MaxTokens != 1200 || chat.Temperature == nil || *chat.Temperature != 0.7 {
		t.Fatalf("params not mapped: %+v", chat)
	}
	if len(chat.Tools) != 1 || chat.Tools[0].Function.Name != "lookup" {
		t.Fatalf("tools not mapped: %+v", chat.Tools)
	}
	if chat.ToolChoice != "auto" {
		t.Fatalf("tool_choice not mapped: %+v", chat.ToolChoice)
	}
	if chat.ResponseFormat.Type != "json_object" {
		t.Fatalf("text.format not mapped: %+v", chat.ResponseFormat)
	}
	if !chat.StreamOptions.IncludeUsage {
		t.Fatal("stream_options.include_usage must be forced on streams")
	}
}

func TestResponsesToChatStringInput(t *testing.T) {
	converted, err := ResponsesToChat([]byte(`{"model":"m","input":"just text"}`))
	if err != nil {
		t.Fatal(err)
	}
	var chat struct {
		Messages []struct {
			Role    string `json:"role"`
			Content string `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(converted, &chat); err != nil {
		t.Fatal(err)
	}
	if len(chat.Messages) != 1 || chat.Messages[0].Role != "user" || chat.Messages[0].Content != "just text" {
		t.Fatalf("string input not mapped: %+v", chat.Messages)
	}
}

func TestResponsesToChatToolCalls(t *testing.T) {
	body := []byte(`{"model":"m","input":[
		{"type":"message","role":"user","content":[{"type":"input_text","text":"weather?"}]},
		{"type":"function_call","call_id":"call_1","name":"get_weather","output":"{\"city\":\"tokyo\"}"},
		{"type":"function_call_output","call_id":"call_1","output":"sunny"}
	]}`)
	converted, err := ResponsesToChat(body)
	if err != nil {
		t.Fatal(err)
	}
	var chat struct {
		Messages []struct {
			Role       string `json:"role"`
			Content    string `json:"content"`
			ToolCallID string `json:"tool_call_id"`
			ToolCalls  []struct {
				ID       string `json:"id"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(converted, &chat); err != nil {
		t.Fatal(err)
	}
	desired := len(chat.Messages)
	if desired != 3 {
		t.Fatalf("expected 3 messages, got %d: %+v", desired, chat.Messages)
	}
	call := chat.Messages[1]
	if call.Role != "assistant" || len(call.ToolCalls) != 1 ||
		call.ToolCalls[0].ID != "call_1" || call.ToolCalls[0].Function.Name != "get_weather" || call.ToolCalls[0].Function.Arguments != `{"city":"tokyo"}` {
		t.Fatalf("function_call not mapped: %+v", call)
	}
	out := chat.Messages[2]
	if out.Role != "tool" || out.ToolCallID != "call_1" || out.Content != "sunny" {
		t.Fatalf("function_call_output not mapped: %+v", out)
	}
}

func TestChatToResponses(t *testing.T) {
	chat := `{
		"id":"chatcmpl-123","object":"chat.completion","created":1720000000,"model":"gpt-4o",
		"choices":[{"index":0,"message":{"role":"assistant","content":"the answer"},"finish_reason":"stop"}],
		"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14,"prompt_tokens_details":{"cached_tokens":6}}
	}`
	converted, err := ChatToResponses([]byte(chat))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Object string `json:"object"`
		Status string `json:"status"`
		Model  string `json:"model"`
		Output []struct {
			Type    string `json:"type"`
			Role    string `json:"role"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"output"`
		Usage struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
			TotalTokens  int `json:"total_tokens"`
			InputDetails struct {
				Cached int `json:"cached_tokens"`
			} `json:"input_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(converted, &doc); err != nil {
		t.Fatalf("converted responses doc invalid: %v (%s)", err, converted)
	}
	if doc.Object != "response" || doc.Status != "completed" || doc.Model != "gpt-4o" {
		t.Fatalf("bad envelope: %+v", doc)
	}
	if len(doc.Output) != 1 || doc.Output[0].Type != "message" || doc.Output[0].Content[0].Text != "the answer" {
		t.Fatalf("output not mapped: %+v", doc.Output)
	}
	if doc.Usage.InputTokens != 10 || doc.Usage.OutputTokens != 4 || doc.Usage.TotalTokens != 14 {
		t.Fatalf("usage not mapped: %+v", doc.Usage)
	}
	if doc.Usage.InputDetails.Cached != 6 {
		t.Fatalf("cached tokens not mapped: %+v", doc.Usage.InputDetails)
	}
}

func TestChatToResponsesToolCall(t *testing.T) {
	chat := `{
		"id":"chatcmpl-2","created":1,"model":"m",
		"choices":[{"index":0,"finish_reason":"tool_calls","message":{"role":"assistant","content":null,
			"tool_calls":[{"id":"call_9","type":"function","function":{"name":"f","arguments":"{\"a\":1}"}}]}}]
	}`
	converted, err := ChatToResponses([]byte(chat))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Output []struct {
			Type      string `json:"type"`
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"output"`
	}
	if err := json.Unmarshal(converted, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Output) != 1 || doc.Output[0].Type != "function_call" || doc.Output[0].Name != "f" || doc.Output[0].Arguments != `{"a":1}` {
		t.Fatalf("tool call not mapped: %+v", doc.Output)
	}
}

func TestChatStreamToResponsesStream(t *testing.T) {
	source := "data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n" +
		"data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Hello\"}}]}\n\n" +
		"data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\" world\"}}]}\n\n" +
		"data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"total_tokens\":5}}\n\n" +
		"data: [DONE]\n\n"
	wrapped := NewChatStreamToResponsesStream(io.NopCloser(strings.NewReader(source)))
	defer wrapped.Close()

	var out strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := wrapped.Read(buf)
		if n > 0 {
			out.Write(buf[:n])
		}
		if err != nil {
			break
		}
	}
	events := out.String()
	for _, want := range []string{
		"event: response.created",
		"event: response.in_progress",
		"event: response.output_item.added",
		"event: response.content_part.added",
		"event: response.output_text.delta",
		"event: response.output_text.done",
		"event: response.content_part.done",
		"event: response.output_item.done",
		"event: response.completed",
	} {
		if !strings.Contains(events, want) {
			t.Fatalf("missing event %q in stream:\n%s", want, events)
		}
	}
	if !strings.Contains(events, "\"delta\":\"Hello\"") || !strings.Contains(events, "\"delta\":\" world\"") {
		t.Fatalf("deltas missing:\n%s", events)
	}
	if !strings.Contains(events, "\"total_tokens\":5") {
		t.Fatalf("usage missing from completed event:\n%s", events)
	}
	// The terminal events are authoritative for Responses clients: they carry
	// the whole answer, and a client that sees an empty final text discards
	// everything it streamed (Codex/ChatGPT blank out the message).
	if got := eventText(t, events, "response.output_text.done"); got != "Hello world" {
		t.Fatalf("output_text.done text = %q, want %q", got, "Hello world")
	}
	if got := eventPartText(t, events, "response.content_part.done"); got != "Hello world" {
		t.Fatalf("content_part.done text = %q, want %q", got, "Hello world")
	}
	if got := eventItemText(t, events, "response.output_item.done"); got != "Hello world" {
		t.Fatalf("output_item.done text = %q, want %q", got, "Hello world")
	}
	if got := completedOutputText(t, events); got != "Hello world" {
		t.Fatalf("response.completed output text = %q, want %q", got, "Hello world")
	}
}

// sseData returns the decoded data payload of the last event with the given
// name from a rendered Responses SSE body.
func sseData(t *testing.T, events, name string) map[string]any {
	t.Helper()
	var payload map[string]any
	found := false
	for _, frame := range strings.Split(events, "\n\n") {
		lines := strings.Split(strings.TrimSpace(frame), "\n")
		if len(lines) == 0 || strings.TrimSpace(lines[0]) != "event: "+name {
			continue
		}
		for _, line := range lines[1:] {
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			payload = map[string]any{}
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &payload); err != nil {
				t.Fatalf("decode %s payload: %v", name, err)
			}
			found = true
		}
	}
	if !found {
		t.Fatalf("event %s missing in:\n%s", name, events)
	}
	return payload
}

func eventText(t *testing.T, events, name string) string {
	t.Helper()
	text, _ := sseData(t, events, name)["text"].(string)
	return text
}

func eventPartText(t *testing.T, events, name string) string {
	t.Helper()
	part, _ := sseData(t, events, name)["part"].(map[string]any)
	text, _ := part["text"].(string)
	return text
}

func eventItemText(t *testing.T, events, name string) string {
	t.Helper()
	item, _ := sseData(t, events, name)["item"].(map[string]any)
	return itemContentText(item)
}

// completedOutputText reads response.output[0]'s text out of the terminal
// response.completed event — the value the client keeps after streaming.
func completedOutputText(t *testing.T, events string) string {
	t.Helper()
	items := completedOutputItems(t, events)
	if len(items) == 0 {
		t.Fatalf("response.completed carries no output items:\n%s", events)
	}
	return itemContentText(items[0])
}

// completedOutputItems returns the output array of the terminal
// response.completed event in order.
func completedOutputItems(t *testing.T, events string) []map[string]any {
	t.Helper()
	response, _ := sseData(t, events, "response.completed")["response"].(map[string]any)
	raw, _ := response["output"].([]any)
	items := make([]map[string]any, 0, len(raw))
	for _, entry := range raw {
		item, _ := entry.(map[string]any)
		items = append(items, item)
	}
	return items
}

// TestChatStreamToResponsesStreamToolCalls covers function-call streaming: the
// chat tool_call deltas assemble into a function_call output item instead of
// being dropped (an agentic client would otherwise get an empty answer and no
// call to execute).
func TestChatStreamToResponsesStreamToolCalls(t *testing.T) {
	source := `data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n" +
		`data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"shell","arguments":"{\"cmd\":"}}]}}]}` + "\n\n" +
		`data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"ls\"}"}}]}}]}` + "\n\n" +
		`data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n" +
		`data: [DONE]` + "\n\n"
	wrapped := NewChatStreamToResponsesStream(io.NopCloser(strings.NewReader(source)))
	defer wrapped.Close()

	events := drainStream(t, wrapped)
	added := sseData(t, events, "response.output_item.added")
	item, _ := added["item"].(map[string]any)
	if item["type"] != "function_call" || item["name"] != "shell" || item["call_id"] != "call_1" {
		t.Fatalf("function_call item not announced: %+v", item)
	}
	argumentsDone, _ := sseData(t, events, "response.function_call_arguments.done")["arguments"].(string)
	if argumentsDone != `{"cmd":"ls"}` {
		t.Fatalf("arguments assembled = %q, want %q", argumentsDone, `{"cmd":"ls"}`)
	}
	if !strings.Contains(events, `"delta":"{\"cmd\":"`) || !strings.Contains(events, `"delta":"\"ls\"}"`) {
		t.Fatalf("argument deltas missing:\n%s", events)
	}
	items := completedOutputItems(t, events)
	if len(items) != 1 {
		t.Fatalf("tool-call-only turn must carry exactly one item, got %d:\n%s", len(items), events)
	}
	if items[0]["type"] != "function_call" || items[0]["name"] != "shell" || items[0]["arguments"] != `{"cmd":"ls"}` {
		t.Fatalf("completed function_call wrong: %+v", items[0])
	}
}

// TestChatStreamToResponsesStreamTextAndToolCall keeps both output kinds in
// first-seen order: text opens the message item, the later call follows it.
func TestChatStreamToResponsesStreamTextAndToolCall(t *testing.T) {
	source := `data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{"content":"let me check"}}]}` + "\n\n" +
		`data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_9","type":"function","function":{"name":"shell","arguments":"{}"}}]}}]}` + "\n\n" +
		`data: [DONE]` + "\n\n"
	wrapped := NewChatStreamToResponsesStream(io.NopCloser(strings.NewReader(source)))
	defer wrapped.Close()

	events := drainStream(t, wrapped)
	items := completedOutputItems(t, events)
	if len(items) != 2 {
		t.Fatalf("expected message + function_call, got %d:\n%s", len(items), events)
	}
	if items[0]["type"] != "message" || itemContentText(items[0]) != "let me check" {
		t.Fatalf("message item wrong: %+v", items[0])
	}
	if items[1]["type"] != "function_call" || items[1]["arguments"] != "{}" {
		t.Fatalf("function_call item wrong: %+v", items[1])
	}
}

// TestChatStreamToResponsesStreamToolCallBeforeText pins the index allocation
// when the call shows up first: output items keep first-seen order rather than
// assuming the message always owns index 0.
func TestChatStreamToResponsesStreamToolCallBeforeText(t *testing.T) {
	source := `data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_3","type":"function","function":{"name":"shell","arguments":"{}"}}]}}]}` + "\n\n" +
		`data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{"content":"done"}}]}` + "\n\n" +
		`data: [DONE]` + "\n\n"
	wrapped := NewChatStreamToResponsesStream(io.NopCloser(strings.NewReader(source)))
	defer wrapped.Close()

	events := drainStream(t, wrapped)
	items := completedOutputItems(t, events)
	if len(items) != 2 {
		t.Fatalf("expected function_call + message, got %d:\n%s", len(items), events)
	}
	if items[0]["type"] != "function_call" || items[1]["type"] != "message" {
		t.Fatalf("items must follow first-seen order, got %s then %s", items[0]["type"], items[1]["type"])
	}
	if itemContentText(items[1]) != "done" {
		t.Fatalf("message item must keep its text: %+v", items[1])
	}
}

// drainStream renders the whole reshaped body.
func drainStream(t *testing.T, wrapped *ChatStreamToResponsesStream) string {
	t.Helper()
	var out strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := wrapped.Read(buf)
		if n > 0 {
			out.Write(buf[:n])
		}
		if err != nil {
			break
		}
	}
	return out.String()
}

func itemContentText(item map[string]any) string {
	content, _ := item["content"].([]any)
	var builder strings.Builder
	for _, raw := range content {
		part, _ := raw.(map[string]any)
		if part["type"] != "output_text" {
			continue
		}
		text, _ := part["text"].(string)
		builder.WriteString(text)
	}
	return builder.String()
}

// A Responses-native client (Codex and friends) sends its cache/tier hints on
// every turn; when the channel only speaks chat/completions they must survive
// the conversion instead of silently disabling prompt caching.
func TestResponsesToChatForwardsCacheAndTierHints(t *testing.T) {
	body := []byte(`{
		"model":"gpt-5",
		"input":"hi",
		"prompt_cache_key":"conv-123",
		"prompt_cache_retention":"24h",
		"service_tier":"priority",
		"user":"u-1",
		"metadata":{"trace":"abc","tenant":"gy"}
	}`)
	converted, err := ResponsesToChat(body)
	if err != nil {
		t.Fatalf("ResponsesToChat: %v", err)
	}
	var chat map[string]any
	if err := json.Unmarshal(converted, &chat); err != nil {
		t.Fatalf("converted chat body not JSON: %v (%s)", err, converted)
	}
	if chat["prompt_cache_key"] != "conv-123" {
		t.Fatalf("prompt_cache_key lost: %v", chat["prompt_cache_key"])
	}
	if chat["prompt_cache_retention"] != "24h" {
		t.Fatalf("prompt_cache_retention lost: %v", chat["prompt_cache_retention"])
	}
	if chat["service_tier"] != "priority" || chat["user"] != "u-1" {
		t.Fatalf("service_tier/user lost: %v / %v", chat["service_tier"], chat["user"])
	}
	metadata, ok := chat["metadata"].(map[string]any)
	if !ok || metadata["trace"] != "abc" || metadata["tenant"] != "gy" {
		t.Fatalf("metadata lost or reshaped: %v", chat["metadata"])
	}

	// Blank or absent hints are omitted entirely so strict chat upstreams
	// never receive empty strings or nulls.
	plain := []byte(`{"model":"gpt-5","input":"hi","prompt_cache_key":"  ","prompt_cache_retention":""}`)
	converted, err = ResponsesToChat(plain)
	if err != nil {
		t.Fatalf("ResponsesToChat plain: %v", err)
	}
	chat = map[string]any{}
	if err := json.Unmarshal(converted, &chat); err != nil {
		t.Fatalf("plain chat body not JSON: %v", err)
	}
	for _, key := range []string{"prompt_cache_key", "prompt_cache_retention", "service_tier", "user", "metadata"} {
		if _, present := chat[key]; present {
			t.Fatalf("%s must be omitted when blank/absent, got %v", key, chat[key])
		}
	}
}

func TestChatToResponsesKeepsReasoningAndProseWithToolCalls(t *testing.T) {
	chat := []byte(`{"id":"cmpl-1","model":"m","choices":[{"finish_reason":"tool_calls","message":{
		"role":"assistant","reasoning_content":"plan the edit","content":"I will edit the file.",
		"tool_calls":[{"id":"call_1","type":"function","function":{"name":"Edit","arguments":"{}"}}]}}]}`)
	converted, err := ChatToResponses(chat)
	if err != nil {
		t.Fatalf("ChatToResponses: %v", err)
	}
	var resp struct {
		Output []map[string]any `json:"output"`
	}
	if err := json.Unmarshal(converted, &resp); err != nil {
		t.Fatalf("responses body not JSON: %v", err)
	}
	var sawReasoning, sawMessage, sawCall bool
	for _, item := range resp.Output {
		switch item["type"] {
		case "reasoning":
			sawReasoning = true
			raw, _ := json.Marshal(item)
			if !strings.Contains(string(raw), "plan the edit") {
				t.Fatalf("reasoning summary missing: %s", raw)
			}
		case "message":
			sawMessage = true
			raw, _ := json.Marshal(item)
			if !strings.Contains(string(raw), "I will edit the file.") {
				t.Fatalf("message prose missing: %s", raw)
			}
		case "function_call":
			sawCall = true
		}
	}
	if !sawReasoning || !sawMessage || !sawCall {
		t.Fatalf("expected reasoning+message+function_call, got %s", converted)
	}
}

func TestChatStreamToResponsesStreamMapsReasoningSummary(t *testing.T) {
	source := "data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"think \"}}]}\n\n" +
		"data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"reasoning_content\":\"more\"}}]}\n\n" +
		"data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"answer\"}}]}\n\n" +
		"data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: [DONE]\n\n"
	wrapped := NewChatStreamToResponsesStream(io.NopCloser(strings.NewReader(source)))
	defer wrapped.Close()
	out, err := io.ReadAll(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	events := string(out)
	for _, want := range []string{
		"event: response.reasoning_summary_part.added",
		"event: response.reasoning_summary_text.delta",
		"\"delta\":\"think \"",
		"\"delta\":\"more\"",
		"event: response.reasoning_summary_text.done",
		"\"text\":\"think more\"",
		"event: response.reasoning_summary_part.done",
		"event: response.completed",
	} {
		if !strings.Contains(events, want) {
			t.Fatalf("missing %q in stream:\n%s", want, events)
		}
	}
	if strings.Count(events, "event: response.completed") != 1 {
		t.Fatalf("expected exactly one completed event:\n%s", events)
	}
}

func TestChatStreamToResponsesStreamTruncatedEmitsFailed(t *testing.T) {
	// No finish_reason and no [DONE]: the upstream stream was cut off (or the
	// proxy duplicate-reasoning guard deliberately dropped the terminal). The
	// translator must report a retryable failure, never fabricate completed.
	source := "data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n" +
		"data: {\"id\":\"cmpl-1\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n"
	wrapped := NewChatStreamToResponsesStream(io.NopCloser(strings.NewReader(source)))
	defer wrapped.Close()
	out, err := io.ReadAll(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	events := string(out)
	if strings.Contains(events, "event: response.completed") {
		t.Fatalf("truncated stream must not emit response.completed:\n%s", events)
	}
	if !strings.Contains(events, "event: response.failed") || !strings.Contains(events, "\"code\":\"stream_disconnected\"") {
		t.Fatalf("truncated stream should emit response.failed with stream_disconnected:\n%s", events)
	}
}

func TestResponsesToChatMergesParallelFunctionCalls(t *testing.T) {
	// Parallel calls arrive as separate function_call items. They must fold
	// into one assistant tool_calls turn that is followed directly by the tool
	// messages: one assistant message per call left the first tool_calls turn
	// followed by another assistant message (chat 400) and turned into a
	// tool_use with no immediate tool_result after Anthropic translation.
	body := []byte(`{"model":"m","input":[
		{"type":"message","role":"user","content":[{"type":"input_text","text":"weather in two cities?"}]},
		{"type":"message","role":"assistant","content":[{"type":"output_text","text":"checking both"}]},
		{"type":"function_call","call_id":"call_1","name":"get_weather","arguments":"{\"city\":\"tokyo\"}"},
		{"type":"function_call","call_id":"call_2","name":"get_weather","arguments":"{\"city\":\"osaka\"}"},
		{"type":"function_call_output","call_id":"call_1","output":"sunny"},
		{"type":"function_call_output","call_id":"call_2","output":"rain"}
	]}`)
	converted, err := ResponsesToChat(body)
	if err != nil {
		t.Fatal(err)
	}
	var chat struct {
		Messages []struct {
			Role       string `json:"role"`
			Content    string `json:"content"`
			ToolCallID string `json:"tool_call_id"`
			ToolCalls  []struct {
				ID       string `json:"id"`
				Function struct {
					Name string `json:"name"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(converted, &chat); err != nil {
		t.Fatal(err)
	}
	if len(chat.Messages) != 4 {
		t.Fatalf("expected user, assistant(2 tool_calls), tool, tool = 4 messages, got %d: %s", len(chat.Messages), converted)
	}
	asst := chat.Messages[1]
	if asst.Role != "assistant" || asst.Content != "checking both" || len(asst.ToolCalls) != 2 {
		t.Fatalf("parallel calls were not folded into one assistant turn: %+v", asst)
	}
	if asst.ToolCalls[0].ID != "call_1" || asst.ToolCalls[1].ID != "call_2" ||
		asst.ToolCalls[0].Function.Name != "get_weather" || asst.ToolCalls[1].Function.Name != "get_weather" {
		t.Fatalf("tool_calls wrong: %+v", asst.ToolCalls)
	}
	if chat.Messages[2].Role != "tool" || chat.Messages[2].ToolCallID != "call_1" ||
		chat.Messages[3].Role != "tool" || chat.Messages[3].ToolCallID != "call_2" {
		t.Fatalf("tool results must directly follow the tool_calls turn: %+v", chat.Messages[2:])
	}
}

func TestResponsesToChatParallelCallsWithoutAssistantProse(t *testing.T) {
	body := []byte(`{"model":"m","input":[
		{"type":"message","role":"user","content":"go"},
		{"type":"function_call","call_id":"c1","name":"a","arguments":"{}"},
		{"type":"function_call","call_id":"c2","name":"b","arguments":"{}"},
		{"type":"function_call_output","call_id":"c1","output":"1"},
		{"type":"function_call_output","call_id":"c2","output":"2"}
	]}`)
	converted, err := ResponsesToChat(body)
	if err != nil {
		t.Fatal(err)
	}
	var chat struct {
		Messages []struct {
			Role      string `json:"role"`
			ToolCalls []struct {
				ID string `json:"id"`
			} `json:"tool_calls"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(converted, &chat); err != nil {
		t.Fatal(err)
	}
	if len(chat.Messages) != 4 || chat.Messages[1].Role != "assistant" || len(chat.Messages[1].ToolCalls) != 2 {
		t.Fatalf("expected one folded assistant tool_calls turn: %s", converted)
	}
}

func TestChatToResponsesMarksTruncatedFinishIncomplete(t *testing.T) {
	for _, tc := range []struct {
		finish string
		reason string
	}{
		{"length", "max_output_tokens"},
		{"content_filter", "content_filter"},
	} {
		chat := `{"id":"chatcmpl-t","created":1,"model":"m","choices":[{"index":0,"finish_reason":"` + tc.finish +
			`","message":{"role":"assistant","content":"partial"}}]}`
		converted, err := ChatToResponses([]byte(chat))
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			Status            string `json:"status"`
			IncompleteDetails struct {
				Reason string `json:"reason"`
			} `json:"incomplete_details"`
			Output []struct {
				Status string `json:"status"`
			} `json:"output"`
		}
		if err := json.Unmarshal(converted, &doc); err != nil {
			t.Fatal(err)
		}
		if doc.Status != "incomplete" || doc.IncompleteDetails.Reason != tc.reason {
			t.Fatalf("%s: status=%q reason=%q (%s)", tc.finish, doc.Status, doc.IncompleteDetails.Reason, converted)
		}
		if len(doc.Output) == 0 || doc.Output[0].Status != "incomplete" {
			t.Fatalf("%s: output item status must be incomplete: %+v", tc.finish, doc.Output)
		}
	}
}

func TestChatStreamToResponsesStreamLengthEmitsIncomplete(t *testing.T) {
	source := "data: {\"id\":\"cmpl-l\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n" +
		"data: {\"id\":\"cmpl-l\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"cut off\"}}]}\n\n" +
		"data: {\"id\":\"cmpl-l\",\"model\":\"gpt\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"length\"}]}\n\n" +
		"data: [DONE]\n\n"
	wrapped := NewChatStreamToResponsesStream(io.NopCloser(strings.NewReader(source)))
	defer wrapped.Close()

	var out strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := wrapped.Read(buf)
		if n > 0 {
			out.Write(buf[:n])
		}
		if err != nil {
			break
		}
	}
	events := out.String()
	if !strings.Contains(events, "event: response.incomplete") ||
		!strings.Contains(events, `"type":"response.incomplete"`) {
		t.Fatalf("finish_reason=length must end with response.incomplete:\n%s", events)
	}
	if strings.Contains(events, "event: response.completed") || strings.Contains(events, `"type":"response.completed"`) {
		t.Fatalf("length-truncated stream must not report response.completed:\n%s", events)
	}
	if !strings.Contains(events, `"status":"incomplete"`) || !strings.Contains(events, `"reason":"max_output_tokens"`) {
		t.Fatalf("missing incomplete status/reason:\n%s", events)
	}
}

func TestResponsesTranslationKeepsUsageDetails(t *testing.T) {
	chat := `{"id":"chatcmpl-u","created":1,"model":"m","choices":[{"index":0,"finish_reason":"stop","message":{"role":"assistant","content":"ok"}}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,"prompt_tokens_details":{"cached_tokens":4},"completion_tokens_details":{"reasoning_tokens":3}}}`
	converted, err := ChatToResponses([]byte(chat))
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Usage struct {
			InputDetails struct {
				Cached int `json:"cached_tokens"`
			} `json:"input_tokens_details"`
			OutputDetails struct {
				Reasoning int `json:"reasoning_tokens"`
			} `json:"output_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(converted, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.Usage.InputDetails.Cached != 4 || doc.Usage.OutputDetails.Reasoning != 3 {
		t.Fatalf("non-stream usage details lost: %s", converted)
	}

	source := "data: {\"id\":\"cmpl-u\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: {\"id\":\"cmpl-u\",\"model\":\"m\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15,\"prompt_tokens_details\":{\"cached_tokens\":4},\"completion_tokens_details\":{\"reasoning_tokens\":3}}}\n\n" +
		"data: [DONE]\n\n"
	wrapped := NewChatStreamToResponsesStream(io.NopCloser(strings.NewReader(source)))
	defer wrapped.Close()
	var out strings.Builder
	buf := make([]byte, 4096)
	for {
		n, err := wrapped.Read(buf)
		if n > 0 {
			out.Write(buf[:n])
		}
		if err != nil {
			break
		}
	}
	events := out.String()
	if !strings.Contains(events, `"cached_tokens":4`) || !strings.Contains(events, `"reasoning_tokens":3`) {
		t.Fatalf("stream usage details lost:\n%s", events)
	}
}

// sseDatas returns every decoded payload for events with the given name in
// order, for streams that repeat an event (two output_item.added frames, ...).
func sseDatas(t *testing.T, events, name string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, frame := range strings.Split(events, "\n\n") {
		lines := strings.Split(strings.TrimSpace(frame), "\n")
		if len(lines) == 0 || strings.TrimSpace(lines[0]) != "event: "+name {
			continue
		}
		for _, line := range lines[1:] {
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			payload := map[string]any{}
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &payload); err != nil {
				t.Fatalf("decode %s payload: %v", name, err)
			}
			out = append(out, payload)
		}
	}
	return out
}

// TestResponsesToChatCustomToolBecomesStringFunction covers the Responses
// custom (freeform) tool type used by Codex's apply_patch: chat upstreams have
// no such tool type, so the request wraps it as a function with one string
// argument and records the name for the response side.
func TestResponsesToChatCustomToolBecomesStringFunction(t *testing.T) {
	body := []byte(`{
		"model":"m",
		"input":"patch it",
		"tools":[{"type":"custom","name":"apply_patch","description":"Edit files.","format":{"type":"grammar","syntax":"lark","definition":"start: /.+/"}}],
		"tool_choice":{"type":"custom","name":"apply_patch"}
	}`)
	converted, dropped, err := ResponsesToChatReport(body)
	if err != nil {
		t.Fatalf("ResponsesToChatReport: %v", err)
	}
	if len(dropped) != 0 {
		t.Fatalf("custom tool must not be reported as dropped: %v", dropped)
	}
	var chat struct {
		Tools []struct {
			Type     string `json:"type"`
			Function struct {
				Name        string `json:"name"`
				Description string `json:"description"`
				Parameters  struct {
					Type       string `json:"type"`
					Properties map[string]struct {
						Type string `json:"type"`
					} `json:"properties"`
					Required []string `json:"required"`
				} `json:"parameters"`
			} `json:"function"`
		} `json:"tools"`
		ToolChoice struct {
			Type     string `json:"type"`
			Function struct {
				Name string `json:"name"`
			} `json:"function"`
		} `json:"tool_choice"`
	}
	if err := json.Unmarshal(converted, &chat); err != nil {
		t.Fatalf("converted chat body not JSON: %v (%s)", err, converted)
	}
	if len(chat.Tools) != 1 || chat.Tools[0].Type != "function" || chat.Tools[0].Function.Name != "apply_patch" {
		t.Fatalf("custom tool not wrapped as function: %+v", chat.Tools)
	}
	desc := chat.Tools[0].Function.Description
	if !strings.Contains(desc, "Edit files.") || !strings.Contains(desc, customToolInputHint) {
		t.Fatalf("wrapper description = %q", desc)
	}
	if _, ok := chat.Tools[0].Function.Parameters.Properties["input"]; !ok || len(chat.Tools[0].Function.Parameters.Required) != 1 || chat.Tools[0].Function.Parameters.Required[0] != "input" {
		t.Fatalf("wrapper parameters wrong: %+v", chat.Tools[0].Function.Parameters)
	}
	if chat.ToolChoice.Type != "function" || chat.ToolChoice.Function.Name != "apply_patch" {
		t.Fatalf("custom tool_choice not mapped: %+v", chat.ToolChoice)
	}
	names := ResponsesCustomToolNames(body)
	if !names["apply_patch"] || len(names) != 1 {
		t.Fatalf("ResponsesCustomToolNames = %v", names)
	}
}

// TestResponsesToChatCustomToolHistoryAndOutputArray checks that custom tool
// calls/results already in the conversation history survive the chat pivot
// (and that array-shaped tool outputs are flattened to text).
func TestResponsesToChatCustomToolHistoryAndOutputArray(t *testing.T) {
	body := []byte(`{
		"model":"m",
		"input":[
			{"type":"message","role":"user","content":"fix"},
			{"type":"custom_tool_call","call_id":"call_1","name":"apply_patch","input":"*** Begin Patch\n+one\n*** End Patch"},
			{"type":"custom_tool_call","call_id":"call_2","name":"apply_patch","input":"*** Begin Patch\n+two\n*** End Patch"},
			{"type":"custom_tool_call_output","call_id":"call_1","output":[{"type":"input_text","text":"patched"},{"type":"input_audio","data":"xx"}]},
			{"type":"custom_tool_call_output","call_id":"call_2","output":"done"}
		]
	}`)
	converted, dropped, err := ResponsesToChatReport(body)
	if err != nil {
		t.Fatalf("ResponsesToChatReport: %v", err)
	}
	if len(dropped) != 0 {
		t.Fatalf("unexpected dropped: %v", dropped)
	}
	var chat struct {
		Messages []struct {
			Role       string `json:"role"`
			Content    string `json:"content"`
			ToolCallID string `json:"tool_call_id"`
			ToolCalls  []struct {
				ID       string `json:"id"`
				Type     string `json:"type"`
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(converted, &chat); err != nil {
		t.Fatalf("converted chat body not JSON: %v (%s)", err, converted)
	}
	if len(chat.Messages) != 4 {
		t.Fatalf("want user + folded assistant + 2 tool messages, got %+v", chat.Messages)
	}
	if chat.Messages[0].Role != "user" || chat.Messages[0].Content != "fix" {
		t.Fatalf("user message wrong: %+v", chat.Messages[0])
	}
	assistant := chat.Messages[1]
	if assistant.Role != "assistant" || len(assistant.ToolCalls) != 2 {
		t.Fatalf("parallel custom calls must fold into one assistant turn: %+v", assistant)
	}
	for i, wantInput := range []string{"*** Begin Patch\n+one\n*** End Patch", "*** Begin Patch\n+two\n*** End Patch"} {
		call := assistant.ToolCalls[i]
		if call.ID != "call_"+string(rune('1'+i)) || call.Function.Name != "apply_patch" {
			t.Fatalf("call %d wrong: %+v", i, call)
		}
		var args struct {
			Input string `json:"input"`
		}
		if err := json.Unmarshal([]byte(call.Function.Arguments), &args); err != nil || args.Input != wantInput {
			t.Fatalf("call %d arguments = %q (%v), want input %q", i, call.Function.Arguments, err, wantInput)
		}
	}
	if chat.Messages[2].Role != "tool" || chat.Messages[2].ToolCallID != "call_1" || chat.Messages[2].Content != "patched" {
		t.Fatalf("array tool output not flattened: %+v", chat.Messages[2])
	}
	if chat.Messages[3].Role != "tool" || chat.Messages[3].ToolCallID != "call_2" || chat.Messages[3].Content != "done" {
		t.Fatalf("string tool output wrong: %+v", chat.Messages[3])
	}
}

// TestChatToResponsesRestoresCustomToolCall verifies the return leg: a chat
// function call for a declared custom tool comes back as custom_tool_call
// with the freeform input unwrapped, while ordinary functions stay
// function_call items.
func TestChatToResponsesRestoresCustomToolCall(t *testing.T) {
	chat := `{
		"id":"chatcmpl-3","created":1,"model":"m",
		"choices":[{"index":0,"finish_reason":"tool_calls","message":{"role":"assistant","content":null,
			"tool_calls":[
				{"id":"call_c","type":"function","function":{"name":"apply_patch","arguments":"{\"input\":\"*** Begin Patch\\n+hi\\n*** End Patch\"}"}},
				{"id":"call_f","type":"function","function":{"name":"lookup","arguments":"{\"q\":1}"}}
			]}}]
	}`
	converted, err := ChatToResponsesWithCustomTools([]byte(chat), map[string]bool{"apply_patch": true})
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Output []struct {
			Type      string `json:"type"`
			Name      string `json:"name"`
			Input     string `json:"input"`
			Arguments string `json:"arguments"`
			CallID    string `json:"call_id"`
			Status    string `json:"status"`
		} `json:"output"`
	}
	if err := json.Unmarshal(converted, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Output) != 2 {
		t.Fatalf("output = %+v", doc.Output)
	}
	first := doc.Output[0]
	if first.Type != "custom_tool_call" || first.Name != "apply_patch" || first.CallID != "call_c" ||
		first.Input != "*** Begin Patch\n+hi\n*** End Patch" || first.Status != "completed" {
		t.Fatalf("custom call not restored: %+v", first)
	}
	if doc.Output[1].Type != "function_call" || doc.Output[1].Arguments != `{"q":1}` {
		t.Fatalf("ordinary function call changed: %+v", doc.Output[1])
	}
	// Without the custom-tool context the same response stays a function_call.
	plain, err := ChatToResponses([]byte(chat))
	if err != nil {
		t.Fatal(err)
	}
	var plainDoc struct {
		Output []struct {
			Type string `json:"type"`
		} `json:"output"`
	}
	if err := json.Unmarshal(plain, &plainDoc); err != nil {
		t.Fatal(err)
	}
	if len(plainDoc.Output) == 0 || plainDoc.Output[0].Type != "function_call" {
		t.Fatalf("plain conversion should keep function_call: %+v", plainDoc.Output)
	}
}

// TestChatStreamToResponsesStreamCustomToolCall streams a wrapper function
// call back as custom_tool_call events, unwrapping the "input" argument into
// the freeform payload Codex consumes.
func TestChatStreamToResponsesStreamCustomToolCall(t *testing.T) {
	source := `data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n" +
		`data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"apply_patch","arguments":"{\"input\":\"*** Begin"}}]}}]}` + "\n\n" +
		`data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":" Patch\"}"}}]}}]}` + "\n\n" +
		`data: {"id":"cmpl-1","model":"gpt","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n" +
		`data: [DONE]` + "\n\n"
	wrapped := NewChatStreamToResponsesStreamWithCustomTools(io.NopCloser(strings.NewReader(source)), map[string]bool{"apply_patch": true})
	defer wrapped.Close()

	events := drainStream(t, wrapped)
	added := sseData(t, events, "response.output_item.added")
	item, _ := added["item"].(map[string]any)
	if item["type"] != "custom_tool_call" || item["name"] != "apply_patch" || item["call_id"] != "call_1" || item["input"] != "" {
		t.Fatalf("custom_tool_call item not announced: %+v", item)
	}
	if _, hasArguments := item["arguments"]; hasArguments {
		t.Fatalf("custom item must not carry arguments: %+v", item)
	}
	if strings.Contains(events, "function_call_arguments") {
		t.Fatalf("custom call must not emit function_call_arguments events:\n%s", events)
	}
	delta := sseData(t, events, "response.custom_tool_call_input.delta")
	if delta["delta"] != "*** Begin Patch" || delta["item_id"] != item["id"] {
		t.Fatalf("custom input delta wrong: %+v", delta)
	}
	done := sseData(t, events, "response.custom_tool_call_input.done")
	if done["input"] != "*** Begin Patch" {
		t.Fatalf("custom input done wrong: %+v", done)
	}
	items := completedOutputItems(t, events)
	if len(items) != 1 || items[0]["type"] != "custom_tool_call" || items[0]["name"] != "apply_patch" ||
		items[0]["input"] != "*** Begin Patch" || items[0]["status"] != "completed" {
		t.Fatalf("completed custom_tool_call wrong: %+v", items)
	}
}

// TestChatStreamToResponsesStreamCustomToolsMixed keeps ordinary functions
// streaming as function_call even when the request also declared custom
// tools, and waits for the name before classifying a call.
func TestChatStreamToResponsesStreamCustomToolsMixed(t *testing.T) {
	source := `data: {"id":"c","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"arguments":"{\"input\":"}}]}}]}` + "\n\n" +
		`data: {"id":"c","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"apply_patch","arguments":"\"hi\"}"}}]}}]}` + "\n\n" +
		`data: {"id":"c","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"call_2","type":"function","function":{"name":"lookup","arguments":"{\"q\":1}"}}]}}]}` + "\n\n" +
		`data: {"id":"c","model":"gpt","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n" +
		`data: [DONE]` + "\n\n"
	wrapped := NewChatStreamToResponsesStreamWithCustomTools(io.NopCloser(strings.NewReader(source)), map[string]bool{"apply_patch": true})
	defer wrapped.Close()

	events := drainStream(t, wrapped)
	addeds := sseDatas(t, events, "response.output_item.added")
	if len(addeds) != 2 {
		t.Fatalf("want 2 output_item.added events, got %d:\n%s", len(addeds), events)
	}
	first, _ := addeds[0]["item"].(map[string]any)
	second, _ := addeds[1]["item"].(map[string]any)
	if first["type"] != "custom_tool_call" || first["name"] != "apply_patch" {
		t.Fatalf("deferred-name call classified wrong: %+v", first)
	}
	if second["type"] != "function_call" || second["name"] != "lookup" {
		t.Fatalf("ordinary function call classified wrong: %+v", second)
	}
	if !strings.Contains(events, `"delta":"{\"q\":1}"`) {
		t.Fatalf("function argument delta missing:\n%s", events)
	}
	items := completedOutputItems(t, events)
	if len(items) != 2 || items[0]["type"] != "custom_tool_call" || items[0]["input"] != "hi" ||
		items[1]["type"] != "function_call" || items[1]["arguments"] != `{"q":1}` {
		t.Fatalf("completed items wrong: %+v", items)
	}
}

func TestChatToResponsesRefusalContentPart(t *testing.T) {
	body := []byte(`{"id":"chatcmpl-1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":null,"refusal":"I can't help with that."},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":4,"total_tokens":7}}`)
	out, err := ChatToResponses(body)
	if err != nil {
		t.Fatal(err)
	}
	var parsed struct {
		Output []struct {
			Type    string `json:"type"`
			Content []struct {
				Type    string `json:"type"`
				Refusal string `json:"refusal"`
			} `json:"content"`
		} `json:"output"`
	}
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("decode: %v\n%s", err, out)
	}
	if len(parsed.Output) != 1 || parsed.Output[0].Type != "message" || len(parsed.Output[0].Content) != 1 ||
		parsed.Output[0].Content[0].Type != "refusal" || parsed.Output[0].Content[0].Refusal != "I can't help with that." {
		t.Fatalf("refusal content part wrong: %s", out)
	}
	if strings.Contains(string(out), "output_text") {
		t.Fatalf("refusal-only message must not carry output_text: %s", out)
	}
}

func TestChatStreamToResponsesStreamRefusal(t *testing.T) {
	source := "data: {\"id\":\"cmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"refusal\":\"I can't \"}}]}\n\n" +
		"data: {\"id\":\"cmpl-1\",\"choices\":[{\"index\":0,\"delta\":{\"refusal\":\"do that.\"}}]}\n\n" +
		"data: {\"id\":\"cmpl-1\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":2,\"completion_tokens\":3,\"total_tokens\":5}}\n\n" +
		"data: [DONE]\n\n"
	wrapped := NewChatStreamToResponsesStream(io.NopCloser(strings.NewReader(source)))
	defer wrapped.Close()
	eventsBytes, err := io.ReadAll(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	events := string(eventsBytes)
	deltas := sseDatas(t, events, "response.refusal.delta")
	if len(deltas) != 2 || deltas[0]["delta"] != "I can't " || deltas[1]["delta"] != "do that." {
		t.Fatalf("refusal deltas wrong: %+v\n%s", deltas, events)
	}
	dones := sseDatas(t, events, "response.refusal.done")
	if len(dones) != 1 || dones[0]["refusal"] != "I can't do that." {
		t.Fatalf("refusal done wrong: %+v\n%s", dones, events)
	}
	items := completedOutputItems(t, events)
	if len(items) != 1 || items[0]["type"] != "message" {
		t.Fatalf("completed items wrong: %+v\n%s", items, events)
	}
	content, _ := items[0]["content"].([]any)
	if len(content) != 1 {
		t.Fatalf("completed refusal content wrong: %+v", items[0])
	}
	part, _ := content[0].(map[string]any)
	if part["type"] != "refusal" || part["refusal"] != "I can't do that." {
		t.Fatalf("completed refusal part wrong: %+v", part)
	}
	if len(sseDatas(t, events, "response.output_text.delta")) != 0 {
		t.Fatalf("refusal-only stream must not emit output_text deltas:\n%s", events)
	}
}

// TestChatStreamToResponsesStreamReusedToolIndex covers upstreams that reuse
// index 0 (or omit the index) for every parallel tool call and identify calls
// only by id: the second call must become its own function_call item instead
// of having its arguments glued onto the first call.
func TestChatStreamToResponsesStreamReusedToolIndex(t *testing.T) {
	source := `data: {"id":"cmpl-r","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_a","type":"function","function":{"name":"read","arguments":"{\"path\":\"a\"}"}}]}}]}` + "\n\n" +
		`data: {"id":"cmpl-r","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_b","type":"function","function":{"name":"grep","arguments":"{\"q\":\""}}]}}]}` + "\n\n" +
		`data: {"id":"cmpl-r","model":"gpt","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"x\"}"}}]}}]}` + "\n\n" +
		`data: {"id":"cmpl-r","model":"gpt","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n" +
		`data: [DONE]` + "\n\n"
	wrapped := NewChatStreamToResponsesStream(io.NopCloser(strings.NewReader(source)))
	defer wrapped.Close()

	events := drainStream(t, wrapped)
	items := completedOutputItems(t, events)
	if len(items) != 2 {
		t.Fatalf("expected two function calls, got %d:\n%s", len(items), events)
	}
	if items[0]["type"] != "function_call" || items[0]["call_id"] != "call_a" || items[0]["name"] != "read" || items[0]["arguments"] != `{"path":"a"}` {
		t.Fatalf("first function_call wrong: %+v", items[0])
	}
	if items[1]["type"] != "function_call" || items[1]["call_id"] != "call_b" || items[1]["name"] != "grep" || items[1]["arguments"] != `{"q":"x"}` {
		t.Fatalf("second function_call wrong: %+v", items[1])
	}
}
