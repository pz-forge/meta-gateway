package proxy

import (
	"encoding/json"
	"regexp"
	"strconv"
	"strings"
)

// droppableRequestParams are the optional OpenAI-style parameters the relay is
// allowed to strip when an upstream rejects them. It intentionally excludes
// fields that carry the request's meaning or shape (model, messages, input,
// tools, stream, max_tokens — handled separately by clamping/renaming).
var droppableRequestParams = []string{
	"temperature",
	"top_p",
	"top_k",
	"frequency_penalty",
	"presence_penalty",
	"logprobs",
	"top_logprobs",
	"stream_options",
	"parallel_tool_calls",
	"reasoning_effort",
	"seed",
	"stop",
	"response_format",
	"tool_choice",
	"n",
	"user",
	"logit_bias",
	"modalities",
	"prediction",
	"service_tier",
	"metadata",
	"safety_identifier",
	"prompt_cache_key",
	"prompt_cache_retention",
	"verbosity",
	"thinking",
	"web_search_options",
}

// rejectMarkers are wording fragments that signal "this parameter is not
// accepted by the upstream" as opposed to "this parameter has a bad value".
// Both cases are fixable by dropping the parameter, so we keep the first set
// wide enough to catch the common providers.
var rejectMarkers = []string{
	"unsupported",
	"not support",
	"does not support",
	"doesn't support",
	"unknown parameter",
	"unrecognized",
	"unexpected",
	"invalid",
	"not allowed",
	"not permitted",
	"extra input",
	"extra field",
	"extra_forbidden",
	"not valid",
	"unexpected keyword",
	"不支持",
	"未知参数",
	"未知字段",
	"无效参数",
	"多余",
	"不允许",
	"没有该参数",
}

var (
	reMaxTokensAtMost   = regexp.MustCompile(`(?i)max_(?:completion_|output_)?tokens[^.\n]{0,80}?(?:at most|<=|no more than|maximum(?: allowed)?(?: is| of)?|max(?:imum)?\s*(?:is|of|:|=)?|最大(?:值)?(?:为|是)?|最多|不能超过|不得超过|上限(?:为|是)?)\s*[:：=]?\s*(\d{1,9})`)
	reMaxTokensGreater  = regexp.MustCompile(`(?i)max_(?:completion_|output_)?tokens\s*[:=]?\s*\d+\s*>\s*(\d{1,9})`)
	reOutputTokensLimit = regexp.MustCompile(`(?i)(?:maximum|max)\s+(?:allowed\s+)?(?:number\s+of\s+)?output\s+tokens(?:\s+for\s+this\s+model)?(?:\s+is)?\s*[:=]?\s*(\d{1,9})`)
	// The ceiling can also sit in parentheses: "max_tokens (1048576) exceeds
	// model's maximum output tokens (393216) for model deepseek-v4.1-flash".
	// The "output" token is required on purpose so the requested value in
	// "max_tokens (1048576)" is never mistaken for the limit.
	reOutputTokensParen = regexp.MustCompile(`(?i)(?:max(?:imum)?(?:\s+allowed)?(?:\s+number\s+of)?\s+output[\s_]+tokens?|max_output_tokens)\s*[\(（]\s*(\d{1,9})\s*[\)）]`)
	reZhOutputLimit     = regexp.MustCompile(`(?:最大输出|输出\s*token\s*上限|最大\s*token\s*数|最大token数)[^0-9]{0,12}(\d{1,9})`)
)

// maxOutputTokensFromError extracts an output-token ceiling from an upstream
// rejection message. Returns 0 when the text carries no usable limit.
func maxOutputTokensFromError(text string) int {
	if text == "" {
		return 0
	}
	lower := strings.ToLower(text)
	if !strings.Contains(lower, "token") && !strings.Contains(lower, "最大") {
		return 0
	}
	candidates := []*regexp.Regexp{reMaxTokensAtMost, reMaxTokensGreater, reOutputTokensLimit, reOutputTokensParen, reZhOutputLimit}
	for _, re := range candidates {
		m := re.FindStringSubmatch(text)
		if len(m) < 2 {
			continue
		}
		n, err := strconv.Atoi(m[1])
		if err != nil {
			continue
		}
		if n >= 256 && n <= 10_000_000 {
			return n
		}
	}
	return 0
}

// applyMaxOutputTokenLimit clamps max_tokens / max_completion_tokens /
// max_output_tokens in a JSON request body to limit. It leaves the body bytes
// untouched when no field exceeds the limit.
func applyMaxOutputTokenLimit(body []byte, limit int) ([]byte, bool) {
	if limit <= 0 || len(body) == 0 {
		return body, false
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return body, false
	}
	changed := false
	for _, key := range []string{"max_tokens", "max_completion_tokens", "max_output_tokens"} {
		raw, ok := obj[key]
		if !ok {
			continue
		}
		var n int64
		if err := json.Unmarshal(raw, &n); err != nil || n <= int64(limit) {
			continue
		}
		obj[key] = json.RawMessage(strconv.Itoa(limit))
		changed = true
	}
	if !changed {
		return body, false
	}
	adapted, err := json.Marshal(obj)
	if err != nil {
		return body, false
	}
	return adapted, true
}

func hasRejectMarker(lower string) bool {
	for _, m := range rejectMarkers {
		if strings.Contains(lower, m) {
			return true
		}
	}
	return false
}

// adaptRequestParams inspects a 400/422 error message and, when it clearly
// blames an optional parameter (or an over-limit max_tokens), rewrites the
// outgoing JSON body so one same-key retry can succeed. It returns the body
// and a list of human-readable actions (empty = no change).
func adaptRequestParams(body []byte, errorText string) ([]byte, []string) {
	if len(body) == 0 || strings.TrimSpace(errorText) == "" {
		return body, nil
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(body, &obj); err != nil {
		return body, nil
	}
	lower := strings.ToLower(errorText)
	reject := hasRejectMarker(lower)
	var actions []string
	changed := false

	// max_tokens <-> max_completion_tokens rename hints. Match only the explicit
	// "use X instead" phrasing so a message that merely mentions both fields
	// does not ping-pong the rename back.
	useMaxCompletion := regexp.MustCompile(`use\s+['"\x60]?max_completion_tokens['"\x60]?\s+instead`)
	useMaxTokens := regexp.MustCompile(`use\s+['"\x60]?max_tokens['"\x60]?\s+instead`)
	if useMaxCompletion.MatchString(lower) {
		_, hasOld := obj["max_tokens"]
		_, hasNew := obj["max_completion_tokens"]
		if hasOld && !hasNew {
			obj["max_completion_tokens"] = obj["max_tokens"]
			delete(obj, "max_tokens")
			actions = append(actions, "rename:max_tokens->max_completion_tokens")
			changed = true
		}
	} else if useMaxTokens.MatchString(lower) {
		_, hasOld := obj["max_tokens"]
		_, hasNew := obj["max_completion_tokens"]
		if hasNew && !hasOld {
			obj["max_tokens"] = obj["max_completion_tokens"]
			delete(obj, "max_completion_tokens")
			actions = append(actions, "rename:max_completion_tokens->max_tokens")
			changed = true
		}
	}

	// max_tokens ceiling: clamp to the reported maximum.
	if limit := maxOutputTokensFromError(errorText); limit > 0 {
		for _, key := range []string{"max_tokens", "max_completion_tokens", "max_output_tokens"} {
			raw, ok := obj[key]
			if !ok {
				continue
			}
			var n int64
			if err := json.Unmarshal(raw, &n); err == nil && n > int64(limit) {
				obj[key] = json.RawMessage(strconv.Itoa(limit))
				actions = append(actions, "clamp:"+key+"="+strconv.Itoa(limit))
				changed = true
			}
		}
	}

	// Drop optional parameters the upstream explicitly rejects.
	if reject {
		for _, param := range droppableRequestParams {
			if _, ok := obj[param]; !ok {
				continue
			}
			if !mentionsParam(lower, param) {
				continue
			}
			delete(obj, param)
			actions = append(actions, "drop:"+param)
			changed = true
		}
	}

	if !changed {
		return body, nil
	}
	adapted, err := json.Marshal(obj)
	if err != nil {
		return body, nil
	}
	return adapted, actions
}

// mentionsParam checks whether the lowercased error text names param as a
// whole token (so "stop" does not match "stop_reason").
func mentionsParam(lower, param string) bool {
	idx := 0
	for {
		i := strings.Index(lower[idx:], param)
		if i < 0 {
			return false
		}
		start := idx + i
		end := start + len(param)
		leftOK := start == 0 || !isParamNameChar(lower[start-1])
		rightOK := end >= len(lower) || !isParamNameChar(lower[end])
		if leftOK && rightOK {
			return true
		}
		idx = end
		if idx >= len(lower) {
			return false
		}
	}
}

func isParamNameChar(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '_'
}

// isReasoningRequest reports whether the request explicitly asks the model to
// reason/think (OpenAI reasoning_effort, reasoning.effort, Anthropic thinking,
// DeepSeek/others enable_thinking). Such requests routinely wait longer than
// the default 30s first-byte budget before emitting the first token.
func isReasoningRequest(body []byte) bool {
	if len(body) == 0 {
		return false
	}
	var probe struct {
		ReasoningEffort string          `json:"reasoning_effort"`
		Reasoning       json.RawMessage `json:"reasoning"`
		Thinking        json.RawMessage `json:"thinking"`
		EnableThinking  *bool           `json:"enable_thinking"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return false
	}
	if strings.TrimSpace(probe.ReasoningEffort) != "" {
		effort := strings.ToLower(strings.TrimSpace(probe.ReasoningEffort))
		if effort != "none" && effort != "off" && effort != "disabled" {
			return true
		}
	}
	if probe.EnableThinking != nil && *probe.EnableThinking {
		return true
	}
	return reasoningValueActive(probe.Reasoning) || reasoningValueActive(probe.Thinking)
}

// reasoningValueActive interprets a reasoning/thinking field that can be a
// bool, a string (effort/type) or an object ({type:"enabled"}, {effort:"high"},
// {budget_tokens:1024}).
func reasoningValueActive(raw json.RawMessage) bool {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" || trimmed == "false" || trimmed == "{}" || trimmed == "[]" || trimmed == `""` {
		return false
	}
	if strings.HasPrefix(trimmed, `"`) {
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			s = strings.ToLower(strings.TrimSpace(s))
			return s != "" && s != "none" && s != "off" && s != "disabled" && s != "false"
		}
		return true
	}
	var obj struct {
		Type         string `json:"type"`
		Effort       string `json:"effort"`
		BudgetTokens *int   `json:"budget_tokens"`
		Enabled      *bool  `json:"enabled"`
	}
	if err := json.Unmarshal(raw, &obj); err != nil {
		return trimmed == "true"
	}
	if obj.Enabled != nil && !*obj.Enabled {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(obj.Type)) {
	case "disabled", "none", "off", "false":
		return false
	}
	if strings.TrimSpace(obj.Effort) != "" {
		effort := strings.ToLower(strings.TrimSpace(obj.Effort))
		if effort != "none" && effort != "off" && effort != "disabled" {
			return true
		}
	}
	if obj.BudgetTokens != nil {
		return *obj.BudgetTokens > 0
	}
	if obj.Type != "" || (obj.Enabled != nil && *obj.Enabled) {
		return true
	}
	if strings.HasPrefix(trimmed, "{") {
		// Non-empty object with unknown keys (e.g. {"exclude":false,"effort":"high"}
		// is covered above; be conservative and treat unknown config as active).
		return true
	}
	return trimmed == "true"
}
