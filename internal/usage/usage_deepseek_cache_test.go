package usage

import (
	"io"
	"strings"
	"testing"
)

// DeepSeek reports prompt-cache hits as prompt_cache_hit_tokens (a subset of
// prompt_tokens), and many OpenAI-compatible relays forward only that field
// while dropping prompt_tokens_details. Losing it bills every cache hit at the
// full input rate instead of the cache rate.

func TestExtractDeepSeekCacheHitTokens(t *testing.T) {
	body := []byte(`{"usage":{"prompt_tokens":1000,"completion_tokens":10,` +
		`"total_tokens":1010,"prompt_cache_hit_tokens":900,"prompt_cache_miss_tokens":100}}`)
	tokens := ExtractFromJSONBody(body)
	if tokens.PromptTokens != 1000 || tokens.CompletionTokens != 10 || tokens.TotalTokens != 1010 {
		t.Fatalf("counts: %+v", tokens)
	}
	if tokens.CacheReadTokens != 900 {
		t.Fatalf("cache read must come from prompt_cache_hit_tokens, got %+v", tokens)
	}
	if !tokens.PromptIncludesCacheRead {
		t.Fatalf("DeepSeek prompt_tokens includes cache hits, got %+v", tokens)
	}
	if got := tokens.BillingInputTokens(); got != 100 {
		t.Fatalf("billing input must be hits-subtracted (100), got %d", got)
	}
}

func TestExtractDeepSeekCacheMissOnly(t *testing.T) {
	// A reported 0 is a real cache miss: the prompt still includes cache hits
	// as a convention (none here), so billing input stays the whole prompt.
	body := []byte(`{"usage":{"prompt_tokens":800,"completion_tokens":5,` +
		`"total_tokens":805,"prompt_cache_hit_tokens":0,"prompt_cache_miss_tokens":800}}`)
	tokens := ExtractFromJSONBody(body)
	if tokens.CacheReadTokens != 0 {
		t.Fatalf("no hits expected, got %+v", tokens)
	}
	if !tokens.PromptIncludesCacheRead {
		t.Fatalf("the field being reported means prompt includes hits, got %+v", tokens)
	}
	if got := tokens.BillingInputTokens(); got != 800 {
		t.Fatalf("billing input must stay 800, got %d", got)
	}
}

func TestExtractOpenAIDetailWinsOverDeepSeekFields(t *testing.T) {
	body := []byte(`{"usage":{"prompt_tokens":1000,"completion_tokens":10,` +
		`"total_tokens":1010,"prompt_tokens_details":{"cached_tokens":700},` +
		`"prompt_cache_hit_tokens":900,"prompt_cache_miss_tokens":100}}`)
	tokens := ExtractFromJSONBody(body)
	if tokens.CacheReadTokens != 700 {
		t.Fatalf("OpenAI detail is authoritative, got %+v", tokens)
	}
}

func TestExtractDeepSeekSplitWithoutPromptTokens(t *testing.T) {
	// Some relays emit only the cache split; hits+misses still reconstruct the
	// whole prompt instead of losing the input entirely.
	body := []byte(`{"usage":{"completion_tokens":7,"prompt_cache_hit_tokens":300,` +
		`"prompt_cache_miss_tokens":200}}`)
	tokens := ExtractFromJSONBody(body)
	if tokens.PromptTokens != 500 {
		t.Fatalf("prompt must be hits+misses (500), got %+v", tokens)
	}
	if tokens.CacheReadTokens != 300 {
		t.Fatalf("cache read: %+v", tokens)
	}
	if tokens.TotalTokens != 507 {
		t.Fatalf("total must be normalized to 507, got %d", tokens.TotalTokens)
	}
	if got := tokens.BillingInputTokens(); got != 200 {
		t.Fatalf("billing input must be the misses (200), got %d", got)
	}
}

func TestTeeStreamDeepSeekCacheUsage(t *testing.T) {
	sse := "data: {\"choices\":[{\"delta\":{\"content\":\"Hi\"},\"index\":0}]}\n\n" +
		"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":10," +
		"\"total_tokens\":1010,\"prompt_cache_hit_tokens\":900,\"prompt_cache_miss_tokens\":100}}\n\n" +
		"data: [DONE]\n\n"
	tee := NewTee(io.NopCloser(strings.NewReader(sse)), true)
	if _, err := io.ReadAll(tee); err != nil {
		t.Fatal(err)
	}
	_ = tee.Close()
	tokens := tee.Tokens()
	if tokens.CacheReadTokens != 900 {
		t.Fatalf("stream cache read must survive the final usage chunk, got %+v", tokens)
	}
	if got := tokens.BillingInputTokens(); got != 100 {
		t.Fatalf("stream billing input must be 100, got %d", got)
	}
}
