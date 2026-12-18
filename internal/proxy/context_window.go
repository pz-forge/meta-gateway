package proxy

import (
	"bytes"
	"encoding/json"
	"log"
	"regexp"
	"strings"
	"unicode/utf8"
)

// Context-window aware routing (borrowed from LiteLLM's context_window_fallbacks
// and Claude Code Router's longContext): when a request's prompt clearly does
// not fit the model a channel would forward to, skip that member before an
// attempt is spent on it. The existing fallback walk (fallback_models / route
// fallback) then lands on a channel with a larger window.

// dataURIPattern matches inline base64 payloads (images, audio, files) so they
// do not count towards the prompt estimate: a single 1MB image would otherwise
// look like a 250k-token prompt. The ;base64 token is matched case-insensitively
// and the payload allows the URL-safe alphabet, since clients and tool outputs
// emit both spellings (a missed match would inflate the estimate enormously).
var dataURIPattern = regexp.MustCompile(`(?i)data:[^"\s]{0,80};base64,[A-Za-z0-9+/=_-]+`)

// EstimatePromptTokens gives a rough, deliberately high estimate of the tokens
// a request body will consume (prompt + requested max output). It returns 0
// when the body is not a JSON object (multipart uploads, form posts), which
// disables the guard for that request.
//
// The estimate is heuristic on purpose: it must be cheap enough to run on every
// request and must never need a tokenizer. ~4 ASCII bytes per token, ~1 token
// per CJK/wide rune, plus a fixed margin for JSON framing and role markers.
func EstimatePromptTokens(body []byte) int {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return 0
	}
	stripped := dataURIPattern.ReplaceAll(body, nil)
	ascii, wide := 0, 0
	for i := 0; i < len(stripped); {
		if stripped[i] < utf8.RuneSelf {
			ascii++
			i++
			continue
		}
		_, size := utf8.DecodeRune(stripped[i:])
		wide++
		i += size
	}
	tokens := ascii/4 + wide + 32
	return tokens + requestMaxOutputTokens(body)
}

// requestMaxOutputTokens returns the largest max-token field the body asks for
// (chat completions, legacy completions and the responses API all name it
// differently). Those tokens share the model's context window with the prompt.
func requestMaxOutputTokens(body []byte) int {
	var head struct {
		MaxTokens           int `json:"max_tokens"`
		MaxCompletionTokens int `json:"max_completion_tokens"`
		MaxOutputTokens     int `json:"max_output_tokens"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		return 0
	}
	out := head.MaxTokens
	if head.MaxCompletionTokens > out {
		out = head.MaxCompletionTokens
	}
	if head.MaxOutputTokens > out {
		out = head.MaxOutputTokens
	}
	if out < 0 {
		return 0
	}
	return out
}

// modelContextWindow returns the declared context window for the model, trying
// the upstream model name first and the client-facing name second (aliases
// often have metadata only under one of the two). 0 = unknown, no guard.
func (s *Service) modelContextWindow(names ...string) int64 {
	if s.db == nil || s.db.ModelMetadata == nil {
		return 0
	}
	for _, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		meta, err := s.db.ModelMetadata.Get(name)
		if err != nil {
			log.Printf("proxy: context window lookup %q: %v", name, err)
			return 0
		}
		if meta != nil && meta.ContextWindow > 0 {
			return meta.ContextWindow
		}
	}
	return 0
}
