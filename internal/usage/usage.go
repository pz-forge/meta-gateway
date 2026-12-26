// Package usage extracts token accounting from OpenAI-compatible responses.
package usage

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"strings"
	"sync"
)

// tokenCount is a JSON token count that tolerates the non-integer forms some
// OpenAI-compatible proxies emit. A float ("prompt_tokens": 12.0 from a JS
// runtime) or a quoted number would otherwise fail json.Unmarshal for the
// whole usage object and drop all metering for the response; invalid, negative
// and oversized values count as 0 instead of poisoning the remaining fields.
type tokenCount int

func (c *tokenCount) UnmarshalJSON(data []byte) error {
	text := strings.TrimSpace(string(data))
	if text == "" || text == "null" {
		*c = 0
		return nil
	}
	if len(text) >= 2 && text[0] == '"' && text[len(text)-1] == '"' {
		text = strings.TrimSpace(text[1 : len(text)-1])
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value <= 0 {
		*c = 0
		return nil
	}
	if value >= math.MaxInt32 {
		*c = tokenCount(math.MaxInt32)
		return nil
	}
	*c = tokenCount(math.Round(value))
	return nil
}

// Tokens holds prompt/completion/total token counts from an upstream response,
// plus cache-token detail (Anthropic cache_read/cache_creation, OpenAI
// prompt_tokens_details.cached_tokens, Gemini usageMetadata.cachedContentTokenCount).
type Tokens struct {
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
	// CacheReadTokens are tokens served from an upstream prompt cache.
	CacheReadTokens int
	// CacheCreationTokens are tokens written into an upstream prompt cache.
	CacheCreationTokens int
	// PromptIncludesCacheRead identifies protocols whose prompt/input count
	// already contains cache hits (OpenAI, Responses and Gemini). The original
	// count remains intact for logs and token quotas; only billing subtracts it.
	PromptIncludesCacheRead bool
	Estimated               bool
	// ReasoningTokens is a provider's separately reported reasoning/thinking
	// count (completion_tokens_details.reasoning_tokens or
	// output_tokens_details.reasoning_tokens). Some OpenAI-compatible
	// providers report it outside completion_tokens and add it into
	// total_tokens; foldSeparateReasoning then includes it in CompletionTokens
	// so output billing stays complete.
	ReasoningTokens int
}

// foldSeparateReasoning includes separately reported reasoning tokens in
// CompletionTokens when the provider's own total confirms they were not
// already counted inside completion_tokens: total_tokens == prompt_tokens +
// completion_tokens + reasoning_tokens. Providers that fold reasoning into
// completion_tokens report total == prompt + completion and keep their split
// untouched; a missing, inconsistent or overflowing total is never guessed at.
func (t *Tokens) foldSeparateReasoning(reasoning int) {
	if reasoning <= 0 || reasoning > math.MaxInt32 {
		return
	}
	t.ReasoningTokens = reasoning
	if t.TotalTokens <= 0 || t.TotalTokens > math.MaxInt32 || t.PromptTokens < 0 || t.CompletionTokens < 0 {
		return
	}
	if int64(t.TotalTokens) != int64(t.PromptTokens)+int64(t.CompletionTokens)+int64(reasoning) {
		return
	}
	t.CompletionTokens += reasoning
}

// Valid reports whether any token field is present.
func (t Tokens) Valid() bool {
	return t.PromptTokens > 0 || t.CompletionTokens > 0 || t.TotalTokens > 0 || t.CacheReadTokens > 0 || t.CacheCreationTokens > 0
}

// Source identifies metered, estimated or missing usage without inventing counts.
func (t Tokens) Source() string {
	if t.Estimated {
		return "estimated"
	}
	if t.Valid() {
		return "upstream"
	}
	return "missing"
}

// Normalize fills TotalTokens when only prompt/completion are set.
func (t Tokens) Normalize() Tokens {
	if t.TotalTokens <= 0 && (t.PromptTokens > 0 || t.CompletionTokens > 0) {
		t.TotalTokens = t.PromptTokens + t.CompletionTokens
	}
	return t
}

// TotalDrift reports how far the upstream's total_tokens sits from the prompt and
// completion counts it shipped alongside it, or 0 when the three numbers agree
// (or when the record carries cache/reasoning detail, where a total larger than
// prompt+completion is legitimate).
//
// Some relays answer with a split that contradicts their own total: production
// saw channels 32/33 report prompt 34373 + completion 46 against total 34412,
// always exactly 7 tokens low. Those numbers are stored as reported on purpose -
// the gateway does not invent replacements for upstream figures - but the drift
// is otherwise invisible, so it is surfaced in billing evidence to make a
// misreporting upstream identifiable instead of silently skewing reconciliation.
func (t Tokens) TotalDrift() int {
	if t.TotalTokens <= 0 || t.PromptTokens <= 0 || t.CompletionTokens <= 0 {
		return 0
	}
	if t.CacheReadTokens > 0 || t.CacheCreationTokens > 0 || t.ReasoningTokens > 0 {
		return 0
	}
	return t.PromptTokens + t.CompletionTokens - t.TotalTokens
}

// BillingInputTokens returns ordinary input plus cache creation, without
// counting cache reads a second time. Zero-valued protocol metadata preserves
// the legacy/internal Anthropic convention: prompt excludes cache detail.
func (t Tokens) BillingInputTokens() int {
	prompt := max(t.PromptTokens, 0)
	if t.PromptIncludesCacheRead {
		prompt = max(prompt-max(t.CacheReadTokens, 0), 0)
	}
	return prompt + max(t.CacheCreationTokens, 0)
}

// ExtractFromJSONBody parses usage from a non-stream OpenAI-style JSON body.
// It understands, in addition to OpenAI's usage object:
//   - Anthropic: usage.cache_read_input_tokens / usage.cache_creation_input_tokens
//   - OpenAI:    usage.prompt_tokens_details.cached_tokens
//   - OpenAI:    usage.completion_tokens_details.reasoning_tokens /
//     usage.output_tokens_details.reasoning_tokens (folded into output only
//     when total_tokens confirms the provider reported reasoning separately)
//   - Gemini:    top-level usageMetadata.promptTokenCount / candidatesTokenCount /
//     totalTokenCount / cachedContentTokenCount
//   - internal:  usage.cache_read_tokens / usage.cache_creation_tokens (adapter pipeline)
type usagePayload struct {
	PromptTokens     tokenCount `json:"prompt_tokens"`
	CompletionTokens tokenCount `json:"completion_tokens"`
	TotalTokens      tokenCount `json:"total_tokens"`
	InputTokens      tokenCount `json:"input_tokens"`
	OutputTokens     tokenCount `json:"output_tokens"`
	// Anthropic cache accounting.
	CacheReadInputTokens     tokenCount `json:"cache_read_input_tokens"`
	CacheCreationInputTokens tokenCount `json:"cache_creation_input_tokens"`
	// Internal adapter-pipeline aliases (converted streams).
	CacheReadTokens     tokenCount `json:"cache_read_tokens"`
	CacheCreationTokens tokenCount `json:"cache_creation_tokens"`
	// OpenAI prompt-token cache detail.
	PromptTokensDetails *struct {
		CachedTokens tokenCount `json:"cached_tokens"`
	} `json:"prompt_tokens_details"`
	InputTokensDetails *struct {
		CachedTokens tokenCount `json:"cached_tokens"`
	} `json:"input_tokens_details"`
	// DeepSeek's native cache accounting. prompt_cache_hit_tokens is a subset
	// of prompt_tokens, the same convention as OpenAI's cached_tokens, and
	// many OpenAI-compatible relays forward only these two fields while
	// dropping prompt_tokens_details. Pointers keep "reported as 0" (a real
	// cache miss) distinguishable from "not reported at all".
	PromptCacheHitTokens  *tokenCount `json:"prompt_cache_hit_tokens"`
	PromptCacheMissTokens *tokenCount `json:"prompt_cache_miss_tokens"`
	// OpenAI reasoning detail, reported outside completion_tokens by some
	// compatible providers (Chat Completions and Responses shapes).
	CompletionTokensDetails *struct {
		ReasoningTokens tokenCount `json:"reasoning_tokens"`
	} `json:"completion_tokens_details"`
	OutputTokensDetails *struct {
		ReasoningTokens tokenCount `json:"reasoning_tokens"`
	} `json:"output_tokens_details"`
}

func ExtractFromJSONBody(body []byte) Tokens {
	var payload struct {
		Usage *usagePayload `json:"usage"`
		// Anthropic message_start places usage under message.usage.
		Message *struct {
			Usage *usagePayload `json:"usage"`
		} `json:"message"`
		// OpenAI Responses streams embed usage under response.usage in the
		// terminal response.completed event.
		Response *struct {
			Usage *usagePayload `json:"usage"`
		} `json:"response"`
		// Gemini top-level usageMetadata (generateContent / streamGenerateContent).
		UsageMetadata *struct {
			PromptTokenCount        tokenCount `json:"promptTokenCount"`
			CandidatesTokenCount    tokenCount `json:"candidatesTokenCount"`
			TotalTokenCount         tokenCount `json:"totalTokenCount"`
			CachedContentTokenCount tokenCount `json:"cachedContentTokenCount"`
		} `json:"usageMetadata"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return Tokens{}
	}
	tokens := Tokens{}
	rawUsage := payload.Usage
	if rawUsage == nil && payload.Message != nil {
		rawUsage = payload.Message.Usage
	}
	if rawUsage == nil && payload.Response != nil {
		rawUsage = payload.Response.Usage
	}
	if rawUsage != nil {
		tokens = Tokens{
			PromptTokens:        int(rawUsage.PromptTokens),
			CompletionTokens:    int(rawUsage.CompletionTokens),
			TotalTokens:         int(rawUsage.TotalTokens),
			CacheReadTokens:     int(rawUsage.CacheReadTokens),
			CacheCreationTokens: int(rawUsage.CacheCreationTokens),
		}
		// OpenAI cached prompt tokens take precedence over Anthropic aliases
		// (the OpenAI field is the authoritative cache-hit count).
		if rawUsage.PromptTokensDetails != nil {
			tokens.PromptIncludesCacheRead = true
			if tokens.CacheReadTokens == 0 {
				tokens.CacheReadTokens = int(rawUsage.PromptTokensDetails.CachedTokens)
			}
		} else if rawUsage.InputTokensDetails != nil {
			tokens.PromptIncludesCacheRead = true
			if tokens.CacheReadTokens == 0 {
				tokens.CacheReadTokens = int(rawUsage.InputTokensDetails.CachedTokens)
			}
		}
		// DeepSeek native cache fields. The OpenAI-style detail above stays
		// authoritative when present; this is the fallback for the relays that
		// forward only prompt_cache_hit_tokens/prompt_cache_miss_tokens.
		// Without it every DeepSeek cache hit would be billed as ordinary
		// input at the full input rate instead of the cache rate.
		if rawUsage.PromptCacheHitTokens != nil {
			tokens.PromptIncludesCacheRead = true
			if tokens.CacheReadTokens == 0 && *rawUsage.PromptCacheHitTokens > 0 {
				tokens.CacheReadTokens = int(*rawUsage.PromptCacheHitTokens)
			}
		}
		// Anthropic cache accounting.
		if tokens.CacheReadTokens == 0 {
			tokens.CacheReadTokens = int(rawUsage.CacheReadInputTokens)
		}
		if tokens.CacheCreationTokens == 0 {
			tokens.CacheCreationTokens = int(rawUsage.CacheCreationInputTokens)
		}
		// Responses / Anthropic-shaped aliases.
		if tokens.PromptTokens == 0 && rawUsage.InputTokens > 0 {
			tokens.PromptTokens = int(rawUsage.InputTokens)
		}
		// A relay that reports only DeepSeek's cache split still tells us the
		// whole prompt: hits plus misses.
		if tokens.PromptTokens == 0 && rawUsage.PromptCacheHitTokens != nil && rawUsage.PromptCacheMissTokens != nil {
			tokens.PromptTokens = int(*rawUsage.PromptCacheHitTokens) + int(*rawUsage.PromptCacheMissTokens)
		}
		if tokens.CompletionTokens == 0 && rawUsage.OutputTokens > 0 {
			tokens.CompletionTokens = int(rawUsage.OutputTokens)
		}
		// Some providers report reasoning separately and add it into
		// total_tokens instead of completion_tokens; bill it as output only
		// when total_tokens proves that split.
		reasoning := 0
		if rawUsage.CompletionTokensDetails != nil {
			reasoning = int(rawUsage.CompletionTokensDetails.ReasoningTokens)
		}
		if reasoning == 0 && rawUsage.OutputTokensDetails != nil {
			reasoning = int(rawUsage.OutputTokensDetails.ReasoningTokens)
		}
		if reasoning > 0 {
			tokens.foldSeparateReasoning(reasoning)
		}
	}
	if payload.UsageMetadata != nil {
		// Gemini shape: usageMetadata at the top level of the response. Some
		// compatible proxies omit totalTokenCount, so Normalize below must be
		// allowed to derive it from prompt/completion counts.
		tokens.PromptIncludesCacheRead = true
		tokens.PromptTokens = int(payload.UsageMetadata.PromptTokenCount)
		tokens.CompletionTokens = int(payload.UsageMetadata.CandidatesTokenCount)
		tokens.TotalTokens = int(payload.UsageMetadata.TotalTokenCount)
		if tokens.CacheReadTokens == 0 {
			tokens.CacheReadTokens = int(payload.UsageMetadata.CachedContentTokenCount)
		}
	}
	return tokens.Normalize()
}

// ExtractFromSSELine parses one SSE data payload for usage fields.
func ExtractFromSSELine(data string) Tokens {
	data = strings.TrimSpace(data)
	if data == "" || data == "[DONE]" {
		return Tokens{}
	}
	return ExtractFromJSONBody([]byte(data))
}

// maxUsageBodyBytes bounds how much of a non-stream body the usage scanner
// keeps. Over the limit the scanner gives up instead of buffering the rest: the
// parse needs the whole JSON document anyway, so a trimmed body would not
// produce usage either, and an upstream that answers with a multi-hundred-
// megabyte document (an embedded payload, a relay's error dump) must not be able
// to pin that much memory on a path every request goes through. The cost is
// honest: an oversized response is recorded without usage, exactly like the
// upstreams that send no usage block at all.
const maxUsageBodyBytes = 4 << 20

// maxSSELineBytes bounds one buffered SSE line. A line longer than this cannot
// be a usage event, and an upstream that streams megabytes without a newline
// must not be able to pin memory for the lifetime of a stream.
const maxSSELineBytes = 1 << 20

// Tee captures usage while copying bytes to the client.
// For non-stream responses it buffers the full body; for stream it scans SSE lines.
type Tee struct {
	Source io.ReadCloser
	Stream bool

	mu        sync.Mutex
	tokens    Tokens
	buf       bytes.Buffer
	line      bytes.Buffer
	dropLine  bool
	tooBig    bool
	closeOnce sync.Once
	closeErr  error
}

func NewTee(source io.ReadCloser, stream bool) *Tee {
	return &Tee{Source: source, Stream: stream}
}

// Read copies from Source, then scans under the accounting lock. Close may
// run concurrently to interrupt an idle upstream; no buffer is touched by IO.
func (t *Tee) Read(p []byte) (int, error) {
	n, err := t.Source.Read(p)
	if n > 0 {
		chunk := p[:n]
		t.mu.Lock()
		if t.Stream {
			if got := t.scanSSE(chunk); got.Valid() {
				t.tokens = mergeTokens(t.tokens, got)
			}
		} else if !t.tooBig {
			// Check before appending so one giant chunk cannot allocate past the
			// cap first and be trimmed afterwards.
			if t.buf.Len()+len(chunk) > maxUsageBodyBytes {
				t.buf = bytes.Buffer{}
				t.tooBig = true
			} else {
				t.buf.Write(chunk)
			}
		}
		t.mu.Unlock()
	}
	return n, err
}

func (t *Tee) Close() error {
	t.closeOnce.Do(func() { t.closeErr = t.close() })
	return t.closeErr
}

func (t *Tee) close() error {
	t.mu.Lock()
	// Flush any trailing SSE line without a final newline.
	if t.Stream && t.line.Len() > 0 {
		if got := t.consumeSSELine(t.line.String()); got.Valid() {
			t.tokens = mergeTokens(t.tokens, got)
		}
		t.line.Reset()
	}
	if !t.Stream && !t.tooBig && t.buf.Len() > 0 {
		// Most upstreams answer without any usage block (or the response is a
		// non-completions payload); skip the full-body JSON parse unless the
		// usage marker is actually present.
		if bytes.Contains(t.buf.Bytes(), []byte("usage")) {
			t.tokens = ExtractFromJSONBody(t.buf.Bytes())
		}
		t.buf = bytes.Buffer{}
	}
	t.mu.Unlock()
	if t.Source != nil {
		return t.Source.Close()
	}
	return nil
}

// Tokens returns the best usage observed so far.
func (t *Tee) Tokens() Tokens {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.tokens.Normalize()
}

// mergeTokens combines usage snapshots that may split prompt/completion and
// cache fields across stream events, as Anthropic does in message_start and
// message_delta. Non-zero fields in the newer snapshot replace older values;
// omitted fields remain available for the final accounting record.
func mergeTokens(previous, next Tokens) Tokens {
	if next.PromptTokens > 0 {
		previous.PromptTokens = next.PromptTokens
		previous.PromptIncludesCacheRead = next.PromptIncludesCacheRead
	}
	if next.PromptIncludesCacheRead {
		previous.PromptIncludesCacheRead = true
	}
	if next.CompletionTokens > 0 {
		previous.CompletionTokens = next.CompletionTokens
	}
	if next.PromptTokens == 0 || next.CompletionTokens == 0 {
		// ExtractFromJSONBody normalizes a partial event into its local total.
		// Do not let that derived partial total replace the merged total.
		previous.TotalTokens = previous.PromptTokens + previous.CompletionTokens
	} else if next.TotalTokens > 0 {
		previous.TotalTokens = next.TotalTokens
	} else {
		previous.TotalTokens = previous.PromptTokens + previous.CompletionTokens
	}
	if next.CacheReadTokens > 0 {
		previous.CacheReadTokens = next.CacheReadTokens
	}
	if next.CacheCreationTokens > 0 {
		previous.CacheCreationTokens = next.CacheCreationTokens
	}
	if next.ReasoningTokens > 0 {
		previous.ReasoningTokens = next.ReasoningTokens
	}
	return previous.Normalize()
}

// scanSSE consumes complete lines from chunk (buffering a trailing partial
// line in t.line) and returns the most recent valid usage snapshot seen.
// Line scanning uses IndexByte instead of a per-byte loop; CR is dropped to
// keep SSE CRLF framing compatible.
func (t *Tee) scanSSE(chunk []byte) Tokens {
	var last Tokens
	for len(chunk) > 0 {
		idx := bytes.IndexByte(chunk, '\n')
		if idx < 0 {
			if !t.dropLine {
				// Check before appending so a single huge chunk cannot allocate
				// past the cap first and get trimmed afterwards.
				if t.line.Len()+len(chunk) > maxSSELineBytes {
					t.line.Reset()
					t.dropLine = true
				} else {
					t.line.Write(chunk)
				}
			}
			break
		}
		head := chunk[:idx]
		chunk = chunk[idx+1:]
		if t.dropLine {
			// Tail end of an oversized line: resume normal framing at this
			// newline instead of parsing a fragment as if it were a whole line.
			t.dropLine = false
			continue
		}
		line := append(t.line.Bytes(), head...)
		t.line.Reset()
		if i := bytes.IndexByte(line, '\r'); i >= 0 {
			line = bytes.ReplaceAll(line, []byte{'\r'}, nil)
		}
		if got := t.consumeSSELine(string(line)); got.Valid() {
			last = mergeTokens(last, got)
		}
	}
	return last
}

// consumeSSELine extracts usage from one SSE line. Returns the parsed tokens
// (possibly zero-valued); callers merge snapshots.
func (t *Tee) consumeSSELine(line string) Tokens {
	line = strings.TrimSpace(line)
	if line == "" {
		return Tokens{}
	}
	payload := ""
	switch {
	case strings.HasPrefix(line, "data:"):
		payload = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
	case strings.HasPrefix(line, "{"):
		// Gemini-style streams emit one complete JSON object per line with no
		// "data:" prefix; treat the bare JSON line as an SSE payload.
		payload = line
	default:
		return Tokens{}
	}
	// Cheap pre-filter: the overwhelming majority of stream lines are content
	// deltas that cannot carry usage (OpenAI usage / Gemini usageMetadata are
	// the only carriers). Skipping the full JSON parse for them keeps long
	// streams near-zero overhead instead of one allocation-heavy Unmarshal per
	// line.
	if !strings.Contains(payload, "usage") {
		return Tokens{}
	}
	return ExtractFromSSELine(payload)
}
