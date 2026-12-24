package adapters

import (
	"encoding/json"
	"io"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/usage"
)

// Gemini reports cache hits and thinking tokens in its own usageMetadata
// fields. Downstream OpenAI clients (new-api, LiteLLM, the Responses pivot)
// only look at the standard *_details blocks, so the conversion has to carry
// both — otherwise a cached Gemini request is billed as a full-price prompt and
// reasoning tokens stay invisible on the client side.
func TestGeminiToChatExposesCacheAndReasoningDetails(t *testing.T) {
	body := []byte(`{
		"candidates": [{
			"content": {"role": "model", "parts": [{"text": "hi"}]},
			"finishReason": "STOP"
		}],
		"usageMetadata": {
			"promptTokenCount": 1000,
			"candidatesTokenCount": 100,
			"thoughtsTokenCount": 50,
			"cachedContentTokenCount": 800,
			"totalTokenCount": 1150
		}
	}`)
	converted, err := geminiToChat(body)
	if err != nil {
		t.Fatalf("geminiToChat: %v", err)
	}
	var outbound struct {
		Usage struct {
			PromptTokens       int `json:"prompt_tokens"`
			CompletionTokens   int `json:"completion_tokens"`
			TotalTokens        int `json:"total_tokens"`
			CacheReadTokens    int `json:"cache_read_tokens"`
			PromptTokenDetails *struct {
				CachedTokens int `json:"cached_tokens"`
			} `json:"prompt_tokens_details"`
			CompletionTokenDetails *struct {
				ReasoningTokens int `json:"reasoning_tokens"`
			} `json:"completion_tokens_details"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(converted, &outbound); err != nil {
		t.Fatalf("decode: %v", err)
	}
	u := outbound.Usage
	if u.PromptTokens != 1000 || u.CompletionTokens != 150 || u.TotalTokens != 1150 {
		t.Fatalf("usage totals = %+v", u)
	}
	if u.CacheReadTokens != 800 {
		t.Fatalf("cache_read_tokens = %d, want 800 (tee alias)", u.CacheReadTokens)
	}
	if u.PromptTokenDetails == nil || u.PromptTokenDetails.CachedTokens != 800 {
		t.Fatalf("prompt_tokens_details = %+v, want cached_tokens 800", u.PromptTokenDetails)
	}
	if u.CompletionTokenDetails == nil || u.CompletionTokenDetails.ReasoningTokens != 50 {
		t.Fatalf("completion_tokens_details = %+v, want reasoning_tokens 50", u.CompletionTokenDetails)
	}
}

func TestGeminiToChatOmitsEmptyUsageDetails(t *testing.T) {
	body := []byte(`{
		"candidates": [{"content": {"role": "model", "parts": [{"text": "hi"}]}, "finishReason": "STOP"}],
		"usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 2, "totalTokenCount": 9}
	}`)
	converted, err := geminiToChat(body)
	if err != nil {
		t.Fatalf("geminiToChat: %v", err)
	}
	var outbound struct {
		Usage map[string]json.RawMessage `json:"usage"`
	}
	if err := json.Unmarshal(converted, &outbound); err != nil {
		t.Fatalf("decode: %v", err)
	}
	for _, key := range []string{"prompt_tokens_details", "completion_tokens_details", "cache_read_tokens"} {
		if _, ok := outbound.Usage[key]; ok {
			t.Fatalf("usage.%s should be omitted when Gemini reported no cache/reasoning tokens", key)
		}
	}
}

func TestGeminiToOpenAIStreamExposesCacheDetails(t *testing.T) {
	upstream := strings.NewReader(
		"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]},\"finishReason\":\"STOP\"}]," +
			"\"usageMetadata\":{\"promptTokenCount\":1000,\"candidatesTokenCount\":100," +
			"\"thoughtsTokenCount\":50,\"cachedContentTokenCount\":800,\"totalTokenCount\":1150}}\n\n",
	)
	raw, err := io.ReadAll(NewGeminiToOpenAIStream(io.NopCloser(upstream)))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	text := string(raw)
	if !strings.Contains(text, `"prompt_tokens_details":{"cached_tokens":800}`) {
		t.Fatalf("stream chunk is missing prompt_tokens_details.cached_tokens: %s", text)
	}
	if !strings.Contains(text, `"completion_tokens_details":{"reasoning_tokens":50}`) {
		t.Fatalf("stream chunk is missing completion_tokens_details.reasoning_tokens: %s", text)
	}
	if !strings.Contains(text, `"cache_read_tokens":800`) {
		t.Fatalf("stream chunk lost the tee alias cache_read_tokens: %s", text)
	}
}

// The converted body must bill exactly like the raw Gemini body: prompt tokens
// include the cache hit, so the metered prompt share is prompt - cached.
func TestGeminiConvertedUsageBillsLikeRawGemini(t *testing.T) {
	raw := []byte(`{
		"candidates": [{"content": {"role": "model", "parts": [{"text": "hi"}]}, "finishReason": "STOP"}],
		"usageMetadata": {"promptTokenCount": 1000, "candidatesTokenCount": 100,
			"cachedContentTokenCount": 800, "totalTokenCount": 1100}
	}`)
	converted, err := geminiToChat(raw)
	if err != nil {
		t.Fatalf("geminiToChat: %v", err)
	}
	rawTokens := usage.ExtractFromJSONBody(raw)
	convertedTokens := usage.ExtractFromJSONBody(converted)
	if rawTokens.PromptTokens != 1000 || rawTokens.CacheReadTokens != 800 {
		t.Fatalf("raw Gemini tokens = %+v", rawTokens)
	}
	if rawTokens.BillingInputTokens() != 200 {
		t.Fatalf("raw Gemini billing prompt = %d, want 200", rawTokens.BillingInputTokens())
	}
	if convertedTokens.BillingInputTokens() != rawTokens.BillingInputTokens() {
		t.Fatalf("converted billing prompt = %d, want %d (same as raw Gemini)",
			convertedTokens.BillingInputTokens(), rawTokens.BillingInputTokens())
	}
	if convertedTokens.CacheReadTokens != 800 || convertedTokens.PromptTokens != 1000 {
		t.Fatalf("converted tokens = %+v", convertedTokens)
	}
}
