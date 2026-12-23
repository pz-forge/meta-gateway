package adapters

import (
	"encoding/json"
	"io"
	"strings"
	"testing"
)

func TestGeminiToChatCountsThoughtTokens(t *testing.T) {
	body := []byte(`{
		"candidates": [{"content": {"role": "model", "parts": [{"text": "42"}]}, "finishReason": "STOP"}],
		"usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 2, "thoughtsTokenCount": 50, "totalTokenCount": 59},
		"modelVersion": "gemini-2.5-pro"
	}`)
	converted, err := geminiToChat(body)
	if err != nil {
		t.Fatalf("geminiToChat: %v", err)
	}
	var outbound struct {
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(converted, &outbound); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if outbound.Usage.PromptTokens != 7 || outbound.Usage.CompletionTokens != 52 || outbound.Usage.TotalTokens != 59 {
		t.Fatalf("usage = %+v, want 7/52/59", outbound.Usage)
	}
}

func TestGeminiStreamCountsThoughtTokens(t *testing.T) {
	sse := "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":1,\"thoughtsTokenCount\":9,\"totalTokenCount\":13}}\n\n"
	stream := NewGeminiToOpenAIStream(io.NopCloser(strings.NewReader(sse)))
	raw, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("convert: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, `"completion_tokens":10`) || !strings.Contains(text, `"total_tokens":13`) {
		t.Fatalf("stream usage missing thought tokens: %s", text)
	}
}
