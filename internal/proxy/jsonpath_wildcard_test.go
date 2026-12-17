package proxy

import (
	"encoding/json"
	"strings"
	"testing"
)

func decodeWildcardDoc(t *testing.T, raw string) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatalf("decode %s: %v", raw, err)
	}
	return doc
}

func TestJSONPathWildcardSet(t *testing.T) {
	doc := decodeWildcardDoc(t, `{"messages":[
		{"role":"user","content":"hi"},
		{"role":"assistant","content":"yo","reasoning_content":"old"},
		"plain"
	]}`)
	if err := jsonPathSet(doc, "messages.#.reasoning_content", "z"); err != nil {
		t.Fatalf("wildcard set: %v", err)
	}
	msgs := doc["messages"].([]any)
	if len(msgs) != 3 {
		t.Fatalf("wildcard set changed the array length: %v", msgs)
	}
	for i := 0; i < 2; i++ {
		m := msgs[i].(map[string]any)
		if m["reasoning_content"] != "z" {
			t.Fatalf("message %d reasoning_content = %v, want z", i, m["reasoning_content"])
		}
	}
	if msgs[2] != "plain" {
		t.Fatalf("non-container element was modified: %v", msgs[2])
	}

	// Nested wildcards, and each element must get its own copy of a composite
	// value (no shared mutable map between messages or content parts).
	nested := decodeWildcardDoc(t, `{"messages":[
		{"content":[{"type":"text","text":"a"},{"type":"text","text":"b"}]},
		{"content":[{"type":"text","text":"c"}]}
	]}`)
	if err := jsonPathSet(nested, "messages.#.content.#.cache_control", map[string]any{"type": "ephemeral"}); err != nil {
		t.Fatalf("nested wildcard set: %v", err)
	}
	firstPart := nested["messages"].([]any)[0].(map[string]any)["content"].([]any)[0].(map[string]any)
	otherPart := nested["messages"].([]any)[1].(map[string]any)["content"].([]any)[0].(map[string]any)
	firstCache, ok := firstPart["cache_control"].(map[string]any)
	if !ok || firstCache["type"] != "ephemeral" {
		t.Fatalf("cache_control not set on first part: %v", firstPart)
	}
	firstCache["type"] = "changed"
	otherCache, ok := otherPart["cache_control"].(map[string]any)
	if !ok || otherCache["type"] != "ephemeral" {
		t.Fatalf("wildcard set aliased one value across elements: %v", otherPart)
	}

	// "#" as the last segment sets every element, also without aliasing.
	whole := decodeWildcardDoc(t, `{"messages":[{"role":"user"},{"role":"assistant"}]}`)
	if err := jsonPathSet(whole, "messages.#", map[string]any{"role": "x", "content": "same"}); err != nil {
		t.Fatalf("final wildcard set: %v", err)
	}
	wmsgs := whole["messages"].([]any)
	wmsgs[0].(map[string]any)["content"] = "changed"
	if wmsgs[1].(map[string]any)["content"] != "same" {
		t.Fatalf("final wildcard set aliased elements: %v", wmsgs)
	}

	// A missing array path under a wildcard creates an empty array, not a
	// literal "#" map key.
	missing := decodeWildcardDoc(t, `{"model":"gpt-4o"}`)
	if err := jsonPathSet(missing, "tools.#.x", "y"); err != nil {
		t.Fatalf("missing wildcard set: %v", err)
	}
	tools, ok := missing["tools"].([]any)
	if !ok || len(tools) != 0 {
		t.Fatalf("missing wildcard container = %#v, want empty []any", missing["tools"])
	}
}

func TestJSONPathWildcardDelete(t *testing.T) {
	doc := decodeWildcardDoc(t, `{"messages":[
		{"role":"user","reasoning_content":"a","content":[{"type":"text","cache_control":{"type":"ephemeral"}},{"type":"text","cache_control":{"type":"ephemeral"}}]},
		{"role":"assistant","content":[{"type":"text","cache_control":{"type":"ephemeral"}}]},
		"plain"
	]}`)
	if err := jsonPathDelete(doc, "messages.#.reasoning_content"); err != nil {
		t.Fatalf("wildcard delete: %v", err)
	}
	if err := jsonPathDelete(doc, "messages.#.content.#.cache_control"); err != nil {
		t.Fatalf("nested wildcard delete: %v", err)
	}
	msgs := doc["messages"].([]any)
	if len(msgs) != 3 {
		t.Fatalf("wildcard delete changed the array length: %v", msgs)
	}
	first := msgs[0].(map[string]any)
	if _, present := first["reasoning_content"]; present {
		t.Fatalf("reasoning_content left behind: %v", first)
	}
	for _, rawPart := range first["content"].([]any) {
		if _, present := rawPart.(map[string]any)["cache_control"]; present {
			t.Fatalf("nested cache_control left behind: %v", rawPart)
		}
	}
	if msgs[2] != "plain" {
		t.Fatalf("non-container element was modified: %v", msgs[2])
	}

	// Deleting a field absent from every element is a no-op, not an error.
	absent := decodeWildcardDoc(t, `{"messages":[{"role":"user"}]}`)
	if err := jsonPathDelete(absent, "messages.#.reasoning_content"); err != nil {
		t.Fatalf("wildcard delete of absent field: %v", err)
	}
	if len(absent["messages"].([]any)) != 1 {
		t.Fatalf("absent wildcard delete changed the array: %v", absent)
	}

	// "#" as the last segment clears the array (wildcard form of numeric index).
	if err := jsonPathDelete(doc, "messages.#"); err != nil {
		t.Fatalf("final wildcard delete: %v", err)
	}
	if got, ok := doc["messages"].([]any); !ok || len(got) != 0 {
		t.Fatalf("final wildcard delete = %#v, want empty array", doc["messages"])
	}
}

// End-to-end through the payload-rule action pipeline: the exact documented
// use case (strip reasoning_content / cache_control from every message or
// content part) now actually mutates the body.
func TestPayloadRulesWildcardActions(t *testing.T) {
	body := []byte(`{"model":"gpt-4o","messages":[
		{"role":"user","reasoning_content":"secret","content":[{"type":"text","text":"a","cache_control":{"type":"ephemeral"}}]},
		{"role":"assistant","reasoning_content":"think","content":[{"type":"text","text":"b","cache_control":{"type":"ephemeral"}}]}
	]}`)
	rules := `[{"name":"strip reasoning","match":{"model":"gpt-*"},"actions":[
		{"op":"delete","path":"messages.#.reasoning_content"},
		{"op":"delete","path":"messages.#.content.#.cache_control"},
		{"op":"set","path":"messages.#.meta.source","value":{"str":"meta-gw"}}
	]}]`
	out, filter, err := ApplyPayloadRules(body, rules, "gpt-4o", "openai", nil)
	if err != nil {
		t.Fatalf("ApplyPayloadRules: %v", err)
	}
	if filter != nil {
		t.Fatalf("unexpected filter: %+v", filter)
	}
	if strings.Contains(string(out), "reasoning_content") {
		t.Fatalf("wildcard delete left reasoning_content: %s", out)
	}
	if strings.Contains(string(out), "cache_control") {
		t.Fatalf("nested wildcard delete left cache_control: %s", out)
	}
	var doc struct {
		Messages []map[string]any `json:"messages"`
	}
	if err := json.Unmarshal(out, &doc); err != nil {
		t.Fatalf("decode output: %v", err)
	}
	if len(doc.Messages) != 2 {
		t.Fatalf("messages = %d, want 2", len(doc.Messages))
	}
	for i, m := range doc.Messages {
		meta, ok := m["meta"].(map[string]any)
		if !ok || meta["source"] != "meta-gw" {
			t.Fatalf("message %d meta = %v, want source meta-gw", i, m["meta"])
		}
		if parts, ok := m["content"].([]any); !ok || len(parts) != 1 {
			t.Fatalf("message %d content = %v", i, m["content"])
		}
	}
}
