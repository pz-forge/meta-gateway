package dsml

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"
)

// malformedDSML mirrors the real leak: prose, then an orphan closing tag chain
// followed by one complete invoke block.
func malformedDSML() string {
	return "So `globMatch` delegates to `store.GlobMatch`. This determines whether #1047 is already covered." +
		"</" + marker + " parameter>\n" +
		"</" + marker + " invoke>\n" +
		"<" + marker + " invoke name=\"Grep\">\n" +
		"<" + marker + " parameter name=\"path\" string=\"true\">/tmp/pr-meta-gateway/internal/store</" + marker + " parameter>\n" +
		"<" + marker + " parameter name=\"pattern\" string=\"true\">func GlobMatch</" + marker + " parameter>\n" +
		"</" + marker + " invoke>\n" +
		"</" + marker + " calls>"
}

func TestContainsMarker(t *testing.T) {
	if !ContainsMarker(malformedDSML()) {
		t.Fatal("expected marker detected")
	}
	if ContainsMarker("just some text and a < b") {
		t.Fatal("no false positive expected")
	}
}

func TestRepairCompletionRecoversInvoke(t *testing.T) {
	msg := map[string]any{
		"role":              "assistant",
		"content":           malformedDSML(),
		"reasoning_content": malformedDSML(),
	}
	root := map[string]any{
		"id":      "c1",
		"object":  "chat.completion",
		"model":   "deepseek-v4.1-flash",
		"choices": []any{map[string]any{"index": 0, "message": msg, "finish_reason": "stop"}},
	}
	raw, _ := json.Marshal(root)

	out, changed := RepairCompletion(raw)
	if !changed {
		t.Fatal("expected repair")
	}
	var got map[string]any
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("repaired body not JSON: %v", err)
	}
	choice := got["choices"].([]any)[0].(map[string]any)
	if fr := choice["finish_reason"]; fr != "tool_calls" {
		t.Fatalf("finish_reason = %v, want tool_calls", fr)
	}
	message := choice["message"].(map[string]any)
	tcs, ok := message["tool_calls"].([]any)
	if !ok || len(tcs) != 1 {
		t.Fatalf("expected 1 tool_call, got %v", message["tool_calls"])
	}
	fn := tcs[0].(map[string]any)["function"].(map[string]any)
	if fn["name"] != "Grep" {
		t.Fatalf("tool name = %v, want Grep", fn["name"])
	}
	args := fn["arguments"].(string)
	if !strings.Contains(args, "/tmp/pr-meta-gateway/internal/store") || !strings.Contains(args, "func GlobMatch") {
		t.Fatalf("arguments missing parsed params: %s", args)
	}
	// No tag fragment may survive in content or reasoning_content.
	for _, field := range []string{"content", "reasoning_content"} {
		if s, _ := message[field].(string); ContainsMarker(s) {
			t.Fatalf("%s still carries DSML markup: %q", field, s)
		}
	}
}

func TestRepairCompletionNoOpOnClean(t *testing.T) {
	raw := []byte(`{"id":"c1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}]}`)
	out, changed := RepairCompletion(raw)
	if changed {
		t.Fatalf("clean body must not be touched, got %s", out)
	}
	if !bytes.Equal(out, raw) {
		t.Fatal("clean body should be returned unchanged")
	}
}

func TestRepairCompletionIgnoresExistingToolCalls(t *testing.T) {
	raw := []byte(`{"choices":[{"index":0,"message":{"role":"assistant","content":"` + marker + `","tool_calls":[{"id":"x","type":"function","function":{"name":"f","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`)
	_, changed := RepairCompletion(raw)
	if changed {
		t.Fatal("a body that already has tool_calls must be left alone")
	}
}

// sse builds one OpenAI chunk frame.
func sse(t *testing.T, chunk map[string]any) string {
	t.Helper()
	b, err := json.Marshal(chunk)
	if err != nil {
		t.Fatal(err)
	}
	return "data: " + string(b) + "\n\n"
}

func chunkFrame(t *testing.T, delta map[string]any, finish any) string {
	return sse(t, map[string]any{
		"id":      "c1",
		"object":  "chat.completion.chunk",
		"created": 1,
		"model":   "deepseek-v4.1-flash",
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": finish}},
	})
}

// splitRunes slices s into chunks of n runes.
func splitRunes(s string, n int) []string {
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

type sseResult struct {
	content   strings.Builder
	reasoning strings.Builder
	toolCalls []map[string]any
	finish    string
	sawDone   bool
	sawMarker bool
}

func parseSSEOut(t *testing.T, out []byte) sseResult {
	t.Helper()
	var res sseResult
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(line[len("data:"):])
		if payload == "[DONE]" {
			res.sawDone = true
			continue
		}
		var chunk struct {
			Choices []struct {
				Delta struct {
					Content          string           `json:"content"`
					ReasoningContent string           `json:"reasoning_content"`
					ToolCalls        []map[string]any `json:"tool_calls"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			t.Fatalf("bad output chunk %q: %v", payload, err)
		}
		for _, c := range chunk.Choices {
			if ContainsMarker(c.Delta.Content) || ContainsMarker(c.Delta.ReasoningContent) {
				res.sawMarker = true
			}
			res.content.WriteString(c.Delta.Content)
			res.reasoning.WriteString(c.Delta.ReasoningContent)
			if len(c.Delta.ToolCalls) > 0 {
				res.toolCalls = append(res.toolCalls, c.Delta.ToolCalls...)
			}
			if c.FinishReason != nil {
				res.finish = *c.FinishReason
			}
		}
	}
	return res
}

func TestStreamGuardRepairsSplitStream(t *testing.T) {
	var in strings.Builder
	in.WriteString(chunkFrame(t, map[string]any{"role": "assistant"}, nil))
	// Reasoning first (as the real upstream emits), split so the marker straddles
	// frame boundaries; then the identical content stream.
	for _, part := range splitRunes(malformedDSML(), 7) {
		in.WriteString(chunkFrame(t, map[string]any{"reasoning_content": part}, nil))
	}
	for _, part := range splitRunes(malformedDSML(), 7) {
		in.WriteString(chunkFrame(t, map[string]any{"content": part}, nil))
	}
	in.WriteString(chunkFrame(t, map[string]any{}, "stop"))
	in.WriteString("data: [DONE]\n\n")

	guard := NewStreamGuard(io.NopCloser(strings.NewReader(in.String())))
	out, err := io.ReadAll(guard)
	if err != nil {
		t.Fatalf("read guarded stream: %v", err)
	}
	res := parseSSEOut(t, out)
	if res.sawMarker {
		t.Fatalf("DSML markup leaked through guard:\n%s", out)
	}
	if len(res.toolCalls) != 1 {
		t.Fatalf("expected 1 recovered tool_call, got %d:\n%s", len(res.toolCalls), out)
	}
	fn, _ := res.toolCalls[0]["function"].(map[string]any)
	if fn["name"] != "Grep" {
		t.Fatalf("recovered tool name = %v, want Grep", fn["name"])
	}
	if args, _ := fn["arguments"].(string); !strings.Contains(args, "func GlobMatch") {
		t.Fatalf("recovered args missing pattern: %v", args)
	}
	if res.finish != "tool_calls" {
		t.Fatalf("finish_reason = %q, want tool_calls", res.finish)
	}
	if !res.sawDone {
		t.Fatal("missing [DONE] terminator")
	}
	if !strings.Contains(res.content.String(), "already covered") {
		t.Fatalf("prose before the tag should survive as content, got %q", res.content.String())
	}
}

func TestStreamGuardPassesCleanStream(t *testing.T) {
	var in strings.Builder
	in.WriteString(chunkFrame(t, map[string]any{"role": "assistant"}, nil))
	for _, part := range splitRunes("Hello, this is a normal answer with no tool calls.", 8) {
		in.WriteString(chunkFrame(t, map[string]any{"content": part}, nil))
	}
	in.WriteString(chunkFrame(t, map[string]any{}, "stop"))
	in.WriteString("data: [DONE]\n\n")

	guard := NewStreamGuard(io.NopCloser(strings.NewReader(in.String())))
	out, err := io.ReadAll(guard)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	res := parseSSEOut(t, out)
	if res.finish != "stop" {
		t.Fatalf("clean stream finish = %q, want stop", res.finish)
	}
	if len(res.toolCalls) != 0 {
		t.Fatalf("clean stream must not gain tool_calls, got %v", res.toolCalls)
	}
	if got := res.content.String(); got != "Hello, this is a normal answer with no tool calls." {
		t.Fatalf("content corrupted: %q", got)
	}
	if !res.sawDone {
		t.Fatal("missing [DONE]")
	}
}

func TestStreamGuardPassesNativeToolCalls(t *testing.T) {
	var in strings.Builder
	in.WriteString(chunkFrame(t, map[string]any{"role": "assistant"}, nil))
	in.WriteString(chunkFrame(t, map[string]any{"tool_calls": []any{map[string]any{"index": 0, "id": "abc", "type": "function", "function": map[string]any{"name": "Bash", "arguments": "{\"cmd\":\"ls\"}"}}}}, nil))
	in.WriteString(chunkFrame(t, map[string]any{}, "tool_calls"))
	in.WriteString("data: [DONE]\n\n")

	guard := NewStreamGuard(io.NopCloser(strings.NewReader(in.String())))
	out, err := io.ReadAll(guard)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	res := parseSSEOut(t, out)
	if len(res.toolCalls) != 1 {
		t.Fatalf("native tool_call lost, got %v:\n%s", res.toolCalls, out)
	}
	fn := res.toolCalls[0]["function"].(map[string]any)
	if fn["name"] != "Bash" {
		t.Fatalf("native tool name = %v, want Bash", fn["name"])
	}
	if res.finish != "tool_calls" {
		t.Fatalf("finish = %q, want tool_calls", res.finish)
	}
}

// proseMention quotes the bare marker token inside a sentence, exactly as an
// assistant explaining the bug would. It contains no '<' before the marker and
// no tag keyword after it, so it is not DSML markup.
func proseMention() string {
	return "The leak is the marker " + marker + " (full-width vertical bars around DSML); " +
		"a real tag looks like an angle bracket followed by " + marker + " invoke name=\"Tool\". Done."
}

func TestRepairCompletionIgnoresProseMention(t *testing.T) {
	msg := map[string]any{"role": "assistant", "content": proseMention()}
	root := map[string]any{
		"id":      "c1",
		"object":  "chat.completion",
		"model":   "deepseek-v4.1-flash",
		"choices": []any{map[string]any{"index": 0, "message": msg, "finish_reason": "stop"}},
	}
	raw, _ := json.Marshal(root)

	out, changed := RepairCompletion(raw)
	if changed {
		t.Fatalf("prose mentioning the marker must not be treated as a leak:\n%s", out)
	}
	if !bytes.Equal(out, raw) {
		t.Fatalf("body mutated despite no tag:\n%s", out)
	}
}

func TestStreamGuardPassesProseMention(t *testing.T) {
	answer := proseMention()
	var in strings.Builder
	in.WriteString(chunkFrame(t, map[string]any{"role": "assistant"}, nil))
	for _, part := range splitRunes(answer, 7) {
		in.WriteString(chunkFrame(t, map[string]any{"content": part}, nil))
	}
	in.WriteString(chunkFrame(t, map[string]any{}, "stop"))
	in.WriteString("data: [DONE]\n\n")

	guard := NewStreamGuard(io.NopCloser(strings.NewReader(in.String())))
	out, err := io.ReadAll(guard)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	res := parseSSEOut(t, out)
	if got := res.content.String(); got != answer {
		t.Fatalf("prose mentioning the marker was truncated:\n got %q\nwant %q", got, answer)
	}
	if len(res.toolCalls) != 0 {
		t.Fatalf("prose must not gain tool_calls, got %v", res.toolCalls)
	}
	if res.finish != "stop" {
		t.Fatalf("finish = %q, want stop", res.finish)
	}
	if !res.sawDone {
		t.Fatal("missing [DONE]")
	}
}
