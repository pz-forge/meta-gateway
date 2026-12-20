package proxy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/lan/meta-gateway/internal/adapters"
)

// Anthropic is the only provider here that needs help with prompt caching: its
// cache is explicit (cache_control breakpoints), while OpenAI and Gemini cache
// long prefixes on their own. So a channel can ask the relay to place the
// breakpoints instead of every client doing it by hand.
//
// The policy lives in channels.auto_prompt_cache as a JSON object:
//
//	{"enabled": true, "min_bytes": 2048, "targets": ["system", "tools", "message"]}
const (
	promptCacheTargetSystem  = "system"
	promptCacheTargetTools   = "tools"
	promptCacheTargetMessage = "message"

	// Tiny prompts are not worth a breakpoint: the cache write surcharge eats
	// whatever the 90% read discount would have saved.
	defaultPromptCacheMinBytes = 1024
	// Anthropic allows at most four breakpoints per request; leave one for the
	// client.
	maxPromptCacheBreakpoints = 4
)

// PromptCachePolicy is a parsed channels.auto_prompt_cache value.
type PromptCachePolicy struct {
	Enabled  bool
	MinBytes int
	Targets  map[string]bool
	// PromptCacheKey also injects OpenAI's prompt_cache_key routing hint (see
	// ApplyPromptCacheKey) for OpenAI-family upstreams.
	PromptCacheKey bool
}

type promptCachePolicyJSON struct {
	Enabled        *bool    `json:"enabled"`
	MinBytes       *int     `json:"min_bytes"`
	Targets        []string `json:"targets"`
	PromptCacheKey *bool    `json:"prompt_cache_key"`
}

func parsePromptCachePolicy(raw string) (PromptCachePolicy, error) {
	policy := PromptCachePolicy{
		MinBytes: defaultPromptCacheMinBytes,
		Targets: map[string]bool{
			promptCacheTargetSystem:  true,
			promptCacheTargetTools:   true,
			promptCacheTargetMessage: true,
		},
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || trimmed == "{}" {
		return policy, nil
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.DisallowUnknownFields()
	var parsed promptCachePolicyJSON
	if err := dec.Decode(&parsed); err != nil {
		return policy, fmt.Errorf("auto_prompt_cache must be a JSON object: %w", err)
	}
	if parsed.Enabled != nil {
		policy.Enabled = *parsed.Enabled
	}
	if parsed.MinBytes != nil {
		if *parsed.MinBytes < 0 {
			return policy, fmt.Errorf("auto_prompt_cache.min_bytes must be >= 0")
		}
		policy.MinBytes = *parsed.MinBytes
	}
	if parsed.PromptCacheKey != nil {
		policy.PromptCacheKey = *parsed.PromptCacheKey
	}
	if len(parsed.Targets) > 0 {
		targets := map[string]bool{}
		for _, target := range parsed.Targets {
			name := strings.ToLower(strings.TrimSpace(target))
			switch name {
			case promptCacheTargetSystem, promptCacheTargetTools, promptCacheTargetMessage:
				targets[name] = true
			default:
				return policy, fmt.Errorf("auto_prompt_cache.targets: unknown target %q (want system, tools or message)", target)
			}
		}
		policy.Targets = targets
	}
	return policy, nil
}

// ValidatePromptCachePolicy checks an admin-supplied channels.auto_prompt_cache
// value before it is stored.
func ValidatePromptCachePolicy(raw string) error {
	_, err := parsePromptCachePolicy(raw)
	return err
}

// ApplyPromptCache writes Anthropic cache_control breakpoints into an
// Anthropic-shaped request body. It returns the body untouched when the policy
// is off, the body is not a JSON object, or nothing needed changing.
func ApplyPromptCache(body []byte, policy PromptCachePolicy) ([]byte, bool) {
	if !policy.Enabled || len(body) < policy.MinBytes {
		return body, false
	}
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return body, false
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		return body, false
	}
	// Anthropic rejects a request with more than maxPromptCacheBreakpoints
	// cache_control blocks, so the budget is shared with whatever the client
	// already set. Checking the count only once and then adding up to three
	// more would overflow the limit whenever the client sent two breakpoints.
	remaining := maxPromptCacheBreakpoints - countCacheBreakpoints(doc)
	if remaining <= 0 {
		return body, false
	}
	changed := false
	if remaining > 0 && policy.Targets[promptCacheTargetSystem] {
		if applyCacheBreakpointToSystem(doc) {
			changed = true
			remaining--
		}
	}
	if remaining > 0 && policy.Targets[promptCacheTargetTools] {
		if applyCacheBreakpointToTools(doc) {
			changed = true
			remaining--
		}
	}
	if remaining > 0 && policy.Targets[promptCacheTargetMessage] {
		if applyCacheBreakpointToMessage(doc) {
			changed = true
			remaining--
		}
	}
	if !changed {
		return body, false
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return body, false
	}
	return out, true
}

func cacheControl() map[string]any {
	return map[string]any{"type": "ephemeral"}
}

func hasCacheControl(block any) bool {
	obj, ok := block.(map[string]any)
	if !ok {
		return false
	}
	_, exists := obj["cache_control"]
	return exists
}

func markCacheControl(block any) bool {
	obj, ok := block.(map[string]any)
	if !ok {
		return false
	}
	if _, exists := obj["cache_control"]; exists {
		return false
	}
	obj["cache_control"] = cacheControl()
	return true
}

// applyCacheBreakpointToSystem caches the whole system prompt, which is the
// part agents resend verbatim on every turn. A bare string has to be lifted
// into a text block first: Anthropic only accepts cache_control on blocks.
func applyCacheBreakpointToSystem(doc map[string]any) bool {
	system, ok := doc["system"]
	if !ok {
		return false
	}
	switch value := system.(type) {
	case string:
		if strings.TrimSpace(value) == "" {
			return false
		}
		doc["system"] = []any{map[string]any{
			"type":          "text",
			"text":          value,
			"cache_control": cacheControl(),
		}}
		return true
	case []any:
		if len(value) == 0 {
			return false
		}
		return markCacheControl(value[len(value)-1])
	case map[string]any:
		return markCacheControl(value)
	default:
		return false
	}
}

// applyCacheBreakpointToTools caches every tool schema up to the last one: the
// tool block is a big static prefix for tool-using agents.
func applyCacheBreakpointToTools(doc map[string]any) bool {
	tools, ok := doc["tools"].([]any)
	if !ok || len(tools) == 0 {
		return false
	}
	return markCacheControl(tools[len(tools)-1])
}

// applyCacheBreakpointToMessage caches the conversation so far by marking the
// newest user turn. Multi-turn agents then only pay for the tail.
func applyCacheBreakpointToMessage(doc map[string]any) bool {
	messages, ok := doc["messages"].([]any)
	if !ok || len(messages) == 0 {
		return false
	}
	for i := len(messages) - 1; i >= 0; i-- {
		message, ok := messages[i].(map[string]any)
		if !ok {
			continue
		}
		if role, _ := message["role"].(string); role != "user" {
			continue
		}
		switch content := message["content"].(type) {
		case string:
			if strings.TrimSpace(content) == "" {
				return false
			}
			message["content"] = []any{map[string]any{
				"type":          "text",
				"text":          content,
				"cache_control": cacheControl(),
			}}
			return true
		case []any:
			if len(content) == 0 {
				return false
			}
			return markCacheControl(content[len(content)-1])
		default:
			return false
		}
	}
	return false
}

func countCacheBreakpoints(doc map[string]any) int {
	count := 0
	if system, ok := doc["system"].([]any); ok {
		for _, block := range system {
			if hasCacheControl(block) {
				count++
			}
		}
	} else if hasCacheControl(doc["system"]) {
		count++
	}
	if tools, ok := doc["tools"].([]any); ok {
		for _, tool := range tools {
			if hasCacheControl(tool) {
				count++
			}
		}
	}
	if messages, ok := doc["messages"].([]any); ok {
		for _, message := range messages {
			obj, ok := message.(map[string]any)
			if !ok {
				continue
			}
			if blocks, ok := obj["content"].([]any); ok {
				for _, block := range blocks {
					if hasCacheControl(block) {
						count++
					}
				}
			}
		}
	}
	return count
}

// ApplyPromptCacheKey injects OpenAI's prompt_cache_key routing hint when the
// body has none. OpenAI caches long prompt prefixes automatically, but the key
// is what keeps requests sharing the same static prefix landing on the same
// cache shard. The value is a stable hash of the static prefix (system /
// instructions / tools plus the first message), so identical conversations get
// identical keys and different ones do not. Bodies that are not JSON objects,
// or that already carry a non-empty prompt_cache_key, are returned untouched.
func ApplyPromptCacheKey(body []byte) ([]byte, bool) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return body, false
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &doc); err != nil {
		return body, false
	}
	if raw, ok := doc["prompt_cache_key"]; ok {
		if s := strings.TrimSpace(string(raw)); s != "" && s != "null" && s != `""` {
			return body, false
		}
	}
	h := sha256.New()
	wrote := false
	for _, field := range []string{"system", "instructions", "tools"} {
		if raw, ok := doc[field]; ok && len(raw) > 0 {
			h.Write(raw)
			h.Write([]byte{0})
			wrote = true
		}
	}
	if raw, ok := doc["messages"]; ok {
		var messages []json.RawMessage
		if err := json.Unmarshal(raw, &messages); err == nil && len(messages) > 0 {
			h.Write(messages[0])
			h.Write([]byte{0})
			wrote = true
		}
	}
	if raw, ok := doc["input"]; ok && len(raw) > 0 {
		h.Write(raw)
		h.Write([]byte{0})
		wrote = true
	}
	if !wrote {
		return body, false
	}
	key, _ := json.Marshal(hex.EncodeToString(h.Sum(nil))[:32])
	doc["prompt_cache_key"] = json.RawMessage(key)
	out, err := json.Marshal(doc)
	if err != nil {
		return body, false
	}
	return out, true
}

// upstreamFamily returns the canonical provider family of the adapter that will
// actually talk to the upstream, unwrapping protocol-composition adapters.
func upstreamFamily(adapter adapters.ForwardAdapter) string {
	for {
		composed, ok := adapter.(*adapters.ComposeForwardAdapter)
		if !ok {
			break
		}
		adapter = composed.Upstream
	}
	return adapters.CanonicalFamily(adapter.Name())
}
