package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/relay"
)

const dsmlMarker = "\uFF5CDSML\uFF5C"

// dsmlLeakFixture mirrors the real corruption: prose, then an orphan closing tag
// chain followed by one otherwise-complete invoke block, duplicated into both
// reasoning_content and content.
func dsmlLeakFixture() string {
	prose := "So `globMatch` delegates to `store.GlobMatch`. This determines whether #1047 is already covered."
	return prose +
		"</" + dsmlMarker + " parameter>\n" +
		"</" + dsmlMarker + " invoke>\n" +
		"<" + dsmlMarker + " invoke name=\"Grep\">\n" +
		"<" + dsmlMarker + " parameter name=\"path\" string=\"true\">/tmp/pr-meta-gateway/internal/store</" + dsmlMarker + " parameter>\n" +
		"<" + dsmlMarker + " parameter name=\"pattern\" string=\"true\">func GlobMatch</" + dsmlMarker + " parameter>\n" +
		"</" + dsmlMarker + " invoke>\n" +
		"</" + dsmlMarker + " calls>"
}

func dsmlChunk(t *testing.T, delta map[string]any, finish any) string {
	t.Helper()
	b, err := json.Marshal(map[string]any{
		"id": "c1", "object": "chat.completion.chunk", "created": 1, "model": "deepseek-v4.1-flash",
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return "data: " + string(b) + "\n\n"
}

// TestDSMLMalformedStreamIsRepaired proves the full routing/adapter/HTTP relay
// path turns a malformed DSML stream into a proper streaming tool_calls delta so
// the downstream agent executes the call instead of stalling.
func TestDSMLMalformedStreamIsRepaired(t *testing.T) {
	var sse strings.Builder
	sse.WriteString(dsmlChunk(t, map[string]any{"role": "assistant"}, nil))
	// Split the fixture so DSML markers straddle frame boundaries.
	pieces := splitIntoRunes(dsmlLeakFixture(), 9)
	for _, p := range pieces {
		sse.WriteString(dsmlChunk(t, map[string]any{"reasoning_content": p}, nil))
	}
	for _, p := range pieces {
		sse.WriteString(dsmlChunk(t, map[string]any{"content": p}, nil))
	}
	sse.WriteString(dsmlChunk(t, map[string]any{}, "stop"))
	sse.WriteString("data: [DONE]\n\n")
	upstreamBody := sse.String()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, part := range strings.SplitAfter(upstreamBody, "\n\n") {
			_, _ = io.WriteString(w, part)
			w.(http.Flusher).Flush()
		}
	}))
	t.Cleanup(server.Close)

	service, db, high, _ := setupProxy(t, relay.NewWithClient(server.Client()))
	service.SetAdapterRegistry(adapters.NewRegistry(nil))
	pointChannelAt(t, db, channelOfMember(t, db, high), server.URL+"/v1")

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "dsml-stream", Model: "model",
		Body:   []byte(`{"model":"model","messages":[{"role":"user","content":"go"}],"stream":true}`),
		Stream: true, PreferMemberID: high,
	})
	if result.Body == nil {
		t.Fatalf("no body: status=%d err=%v", result.StatusCode, result.Err)
	}
	defer result.Body.Close()
	out, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), dsmlMarker) {
		t.Fatalf("DSML markup leaked to the client:\n%s", out)
	}
	var sawToolCall, sawFinish bool
	var recoveredName, recoveredArgs string
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(line[len("data:"):])
		if payload == "[DONE]" {
			continue
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					ToolCalls []struct {
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			t.Fatalf("bad downstream chunk %q: %v", payload, err)
		}
		for _, c := range chunk.Choices {
			for _, tc := range c.Delta.ToolCalls {
				sawToolCall = true
				recoveredName = tc.Function.Name
				recoveredArgs = tc.Function.Arguments
			}
			if c.FinishReason != nil && *c.FinishReason == "tool_calls" {
				sawFinish = true
			}
		}
	}
	if !sawToolCall {
		t.Fatalf("no tool_calls recovered downstream:\n%s", out)
	}
	if recoveredName != "Grep" {
		t.Fatalf("recovered tool name = %q, want Grep", recoveredName)
	}
	if !strings.Contains(recoveredArgs, "func GlobMatch") {
		t.Fatalf("recovered args missing pattern: %q", recoveredArgs)
	}
	if !sawFinish {
		t.Fatalf("missing finish_reason=tool_calls:\n%s", out)
	}
}

// TestDSMLMalformedNonStreamIsRepaired is the non-stream counterpart: an
// upstream chat completion whose content carries the leaked markup must come
// back as a proper tool_calls message with the prose preserved.
func TestDSMLMalformedNonStreamIsRepaired(t *testing.T) {
	fixture := dsmlLeakFixture()
	upstreamBody, err := json.Marshal(map[string]any{
		"id": "c1", "object": "chat.completion", "created": 1, "model": "deepseek-v4.1-flash",
		"choices": []any{map[string]any{
			"index":         0,
			"finish_reason": "stop",
			"message": map[string]any{
				"role":              "assistant",
				"content":           fixture,
				"reasoning_content": fixture,
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(upstreamBody)
	}))
	t.Cleanup(server.Close)

	service, db, high, _ := setupProxy(t, relay.NewWithClient(server.Client()))
	service.SetAdapterRegistry(adapters.NewRegistry(nil))
	pointChannelAt(t, db, channelOfMember(t, db, high), server.URL+"/v1")

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "dsml-nonstream", Model: "model",
		Body:   []byte(`{"model":"model","messages":[{"role":"user","content":"go"}],"stream":false}`),
		Stream: false, PreferMemberID: high,
	})
	if result.Body == nil {
		t.Fatalf("no body: status=%d err=%v", result.StatusCode, result.Err)
	}
	defer result.Body.Close()
	out, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), dsmlMarker) {
		t.Fatalf("DSML markup leaked to the client:\n%s", out)
	}
	var completion struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
				ToolCalls        []struct {
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(out, &completion); err != nil {
		t.Fatalf("bad downstream body %s: %v", out, err)
	}
	if len(completion.Choices) != 1 {
		t.Fatalf("choices = %d, want 1: %s", len(completion.Choices), out)
	}
	choice := completion.Choices[0]
	if choice.FinishReason != "tool_calls" {
		t.Fatalf("finish_reason = %q, want tool_calls", choice.FinishReason)
	}
	if len(choice.Message.ToolCalls) != 1 || choice.Message.ToolCalls[0].Function.Name != "Grep" {
		t.Fatalf("tool_calls = %+v, want one Grep call", choice.Message.ToolCalls)
	}
	if !strings.Contains(choice.Message.ToolCalls[0].Function.Arguments, "func GlobMatch") {
		t.Fatalf("args missing pattern: %q", choice.Message.ToolCalls[0].Function.Arguments)
	}
	if !strings.Contains(choice.Message.Content, "store.GlobMatch") {
		t.Fatalf("prose lost from content: %q", choice.Message.Content)
	}
	if strings.Contains(choice.Message.ReasoningContent, "DSML") || strings.Contains(choice.Message.ReasoningContent, "invoke") {
		t.Fatalf("reasoning_content still carries markup: %q", choice.Message.ReasoningContent)
	}
}

// TestDSMLProseMentionIsNotTruncated guards the regression where an assistant
// that merely quotes the marker while explaining DSML had its reply cut short
// at the quoted marker: prose with no real tag must pass through untouched.
func TestDSMLProseMentionIsNotTruncated(t *testing.T) {
	answer := "The leak is the marker " + dsmlMarker + " (full-width bars around DSML); " +
		"a real tag uses angle brackets. Done."
	var sse strings.Builder
	sse.WriteString(dsmlChunk(t, map[string]any{"role": "assistant"}, nil))
	for _, p := range splitIntoRunes(answer, 9) {
		sse.WriteString(dsmlChunk(t, map[string]any{"content": p}, nil))
	}
	sse.WriteString(dsmlChunk(t, map[string]any{}, "stop"))
	sse.WriteString("data: [DONE]\n\n")
	upstreamBody := sse.String()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, part := range strings.SplitAfter(upstreamBody, "\n\n") {
			_, _ = io.WriteString(w, part)
			w.(http.Flusher).Flush()
		}
	}))
	t.Cleanup(server.Close)

	service, db, high, _ := setupProxy(t, relay.NewWithClient(server.Client()))
	service.SetAdapterRegistry(adapters.NewRegistry(nil))
	pointChannelAt(t, db, channelOfMember(t, db, high), server.URL+"/v1")

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "dsml-prose", Model: "model",
		Body:   []byte(`{"model":"model","messages":[{"role":"user","content":"go"}],"stream":true}`),
		Stream: true, PreferMemberID: high,
	})
	if result.Body == nil {
		t.Fatalf("no body: status=%d err=%v", result.StatusCode, result.Err)
	}
	defer result.Body.Close()
	out, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}

	var gotContent strings.Builder
	var sawToolCall bool
	finish := ""
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(line[len("data:"):])
		if payload == "[DONE]" {
			continue
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content   string           `json:"content"`
					ToolCalls []map[string]any `json:"tool_calls"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			t.Fatalf("bad downstream chunk %q: %v", payload, err)
		}
		for _, c := range chunk.Choices {
			gotContent.WriteString(c.Delta.Content)
			if len(c.Delta.ToolCalls) > 0 {
				sawToolCall = true
			}
			if c.FinishReason != nil {
				finish = *c.FinishReason
			}
		}
	}
	if got := gotContent.String(); got != answer {
		t.Fatalf("prose mentioning the marker was truncated:\n got %q\nwant %q", got, answer)
	}
	if sawToolCall {
		t.Fatal("prose must not be converted into tool_calls")
	}
	if finish != "stop" {
		t.Fatalf("finish = %q, want stop", finish)
	}
}

func splitIntoRunes(s string, n int) []string {
	r := []rune(s)
	var out []string
	for i := 0; i < len(r); i += n {
		end := i + n
		if end > len(r) {
			end = len(r)
		}
		out = append(out, string(r[i:end]))
	}
	return out
}
