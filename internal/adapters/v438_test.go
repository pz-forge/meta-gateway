package adapters

import (
	"encoding/json"
	"testing"
)

// v4.38.0 — ported kernels:
//   * #3215: drop empty text parts before they reach a strict upstream.
//   * #8376: carry a chat-expressible retention out of a structured
//     prompt_cache_options object instead of silently dropping it.

// convChatMessage is a minimal view of a converted chat/completions message whose
// content may be either a plain string or a multipart array.
type convChatMessage struct {
	Role    string          `json:"role"`
	Content json.RawMessage `json:"content"`
}

func parseChatMessages(t *testing.T, converted []byte) []convChatMessage {
	t.Helper()
	var chat struct {
		Messages []convChatMessage `json:"messages"`
	}
	if err := json.Unmarshal(converted, &chat); err != nil {
		t.Fatalf("converted chat body not JSON: %v (%s)", err, converted)
	}
	return chat.Messages
}

// TestResponsesToChatDropsEmptyTextParts proves a vision user turn with an
// empty text part no longer emits {"type":"text","text":""} alongside the image.
func TestResponsesToChatDropsEmptyTextParts(t *testing.T) {
	body := []byte(`{
		"model":"gpt-4o",
		"input":[
			{"type":"message","role":"user","content":[
				{"type":"input_text","text":""},
				{"type":"input_image","image_url":"http://example.test/a.png"},
				{"type":"input_text","text":"describe"}
			]}
		]
	}`)
	converted, err := ResponsesToChat(body)
	if err != nil {
		t.Fatalf("ResponsesToChat: %v", err)
	}
	msgs := parseChatMessages(t, converted)
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message, got %d", len(msgs))
	}
	var parts []map[string]any
	if err := json.Unmarshal(msgs[0].Content, &parts); err != nil {
		t.Fatalf("content should be a multipart array, got %s: %v", msgs[0].Content, err)
	}
	var sawText, sawNonText bool
	for _, p := range parts {
		switch p["type"] {
		case "text":
			text, _ := p["text"].(string)
			if text == "" {
				t.Fatalf("empty text part leaked into chat content: %v", parts)
			}
			sawText = true
		default:
			sawNonText = true
		}
	}
	if !sawText || !sawNonText {
		t.Fatalf("expected both text and image parts to survive, got %v", parts)
	}
}

// TestResponsesToChatPromptCacheOptions checks the #8376 kernel: a structured
// prompt_cache_options is mapped to a chat-compatible prompt_cache_retention
// only when expressible, and never overrides an explicit flat retention.
func TestResponsesToChatPromptCacheOptions(t *testing.T) {
	cases := []struct {
		name      string
		body      string
		wantRet   string // expected prompt_cache_retention, "" means absent
		wantExist bool
	}{
		{
			name:      "ttl_24h_string",
			body:      `{"model":"m","input":"hi","prompt_cache_options":{"ttl":"24h"}}`,
			wantRet:   "24h",
			wantExist: true,
		},
		{
			name:      "retention_in_memory",
			body:      `{"model":"m","input":"hi","prompt_cache_options":{"retention":"in-memory"}}`,
			wantRet:   "in_memory",
			wantExist: true,
		},
		{
			name:      "ttl_numeric_2d",
			body:      `{"model":"m","input":"hi","prompt_cache_options":{"ttl":172800}}`,
			wantRet:   "24h",
			wantExist: true,
		},
		{
			name:      "ttl_30m_not_expressible",
			body:      `{"model":"m","input":"hi","prompt_cache_options":{"ttl":"30m","mode":"explicit","prewarm":true}}`,
			wantExist: false,
		},
		{
			name:      "flat_retention_wins",
			body:      `{"model":"m","input":"hi","prompt_cache_retention":"in_memory","prompt_cache_options":{"ttl":"24h"}}`,
			wantRet:   "in_memory",
			wantExist: true,
		},
		{
			name:      "absent",
			body:      `{"model":"m","input":"hi"}`,
			wantExist: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			converted, err := ResponsesToChat([]byte(tc.body))
			if err != nil {
				t.Fatalf("ResponsesToChat: %v", err)
			}
			var chat map[string]any
			if err := json.Unmarshal(converted, &chat); err != nil {
				t.Fatalf("converted chat body not JSON: %v", err)
			}
			got, present := chat["prompt_cache_retention"]
			if present != tc.wantExist {
				t.Fatalf("prompt_cache_retention presence = %v, want %v (value=%v)", present, tc.wantExist, got)
			}
			if tc.wantExist && got != tc.wantRet {
				t.Fatalf("prompt_cache_retention = %v, want %q", got, tc.wantRet)
			}
			// The proprietary options object itself must never be forwarded.
			if _, leaked := chat["prompt_cache_options"]; leaked {
				t.Fatalf("prompt_cache_options must not be forwarded to a chat upstream")
			}
		})
	}
}

// TestChatToAnthropicMessagesDropsEmptyTurns proves empty user turns and a
// tool call with a blank name no longer produce empty text blocks / empty
// content that Anthropic rejects.
func TestChatToAnthropicMessagesDropsEmptyTurns(t *testing.T) {
	body := []byte(`{
		"model":"claude-x",
		"messages":[
			{"role":"system","content":"you are helpful"},
			{"role":"user","content":[{"type":"text","text":""}]},
			{"role":"assistant","content":"","tool_calls":[{"id":"t1","type":"function","function":{"name":"","arguments":"{}"}}]},
			{"role":"user","content":"hi there"}
		]
	}`)
	converted, err := ChatToAnthropicMessages(body)
	if err != nil {
		t.Fatalf("ChatToAnthropicMessages: %v", err)
	}
	var out struct {
		System   string `json:"system"`
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(converted, &out); err != nil {
		t.Fatalf("anthropic body not JSON: %v (%s)", err, converted)
	}
	if out.System == "" {
		t.Fatalf("system prompt lost")
	}
	if len(out.Messages) != 1 || out.Messages[0].Role != "user" {
		t.Fatalf("expected only the non-empty user turn, got %s", converted)
	}
	// Content may be a string or blocks; assert it never contains an empty text.
	if string(out.Messages[0].Content) == `""` {
		t.Fatalf("empty user content leaked: %s", converted)
	}
	var blocks []map[string]any
	if json.Unmarshal(out.Messages[0].Content, &blocks) == nil {
		for _, b := range blocks {
			if b["type"] == "text" {
				if s, _ := b["text"].(string); s == "" {
					t.Fatalf("empty text block leaked: %s", converted)
				}
			}
		}
	}
}
