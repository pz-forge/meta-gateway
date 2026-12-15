package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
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
}

type promptCachePolicyJSON struct {
	Enabled  *bool    `json:"enabled"`
	MinBytes *int     `json:"min_bytes"`
	Targets  []string `json:"targets"`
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
	if countCacheBreakpoints(doc) >= maxPromptCacheBreakpoints {
		return body, false
	}
	changed := false
	if policy.Targets[promptCacheTargetSystem] {
		changed = applyCacheBreakpointToSystem(doc) || changed
	}
	if policy.Targets[promptCacheTargetTools] {
		changed = applyCacheBreakpointToTools(doc) || changed
	}
	if policy.Targets[promptCacheTargetMessage] {
		changed = applyCacheBreakpointToMessage(doc) || changed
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
