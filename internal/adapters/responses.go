// Responses API ↔ chat completions conversion. The gateway's internal pivot
// protocol is OpenAI chat/completions; the Responses wire contract (used by
// Codex and the OpenAI Agents/SDK tooling) is expressed through this converter.
// Text, image URLs and function tools are mapped; file IDs and
// response-stored state are intentionally out of scope for upstreams that do
// not natively speak the Responses protocol.
package adapters

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// chatConvMessage mirrors the chat messages shape used by this converter —
// the pivot format the composed adapters exchange.
type chatConvMessage struct {
	Role             string         `json:"role"`
	Content          any            `json:"content,omitempty"`
	ReasoningContent string         `json:"reasoning_content,omitempty"`
	Reasoning        string         `json:"reasoning,omitempty"`
	ToolCalls        []chatConvCall `json:"tool_calls,omitempty"`
	ToolCallID       string         `json:"tool_call_id,omitempty"`
	Refusal          string         `json:"refusal,omitempty"`
}

type chatConvCall struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// anthropicToolUseBlocks renders OpenAI tool_calls as Anthropic tool_use blocks.
// A nameless call is dropped — Anthropic rejects a tool_use without a name, and
// nothing could answer it anyway — and a missing id gets the "toolu_<name>"
// placeholder both directions of the Anthropic translation use.
func anthropicToolUseBlocks(calls []chatConvCall) []map[string]any {
	blocks := make([]map[string]any, 0, len(calls))
	for _, call := range calls {
		name := strings.TrimSpace(call.Function.Name)
		if name == "" {
			continue
		}
		id := strings.TrimSpace(call.ID)
		if id == "" {
			id = "toolu_" + name
		}
		blocks = append(blocks, map[string]any{
			"type": "tool_use", "id": id, "name": name,
			"input": json.RawMessage(jsonObjectOrEmpty(json.RawMessage(call.Function.Arguments))),
		})
	}
	return blocks
}

// responsesRequest is the subset of the Responses request document the
// translator round-trips. Unknown fields are dropped, never forwarded
// half-way: a chat upstream would reject them anyway.
type responsesRequest struct {
	PreviousResponseID string          `json:"previous_response_id"`
	Conversation       json.RawMessage `json:"conversation"`
	Background         bool            `json:"background"`
	Model              string          `json:"model"`
	Instructions       any             `json:"instructions"`
	Input              json.RawMessage `json:"input"`
	MaxOutputTokens    *int            `json:"max_output_tokens"`
	Temperature        *float64        `json:"temperature"`
	TopP               *float64        `json:"top_p"`
	Stop               json.RawMessage `json:"stop"`
	Stream             bool            `json:"stream"`
	Tools              []responsesTool `json:"tools"`
	ToolChoice         json.RawMessage `json:"tool_choice"`
	ParallelCalls      *bool           `json:"parallel_tool_calls"`
	Reasoning          *struct {
		Effort  string `json:"effort"`
		Summary string `json:"summary"`
	} `json:"reasoning"`
	Text *struct {
		Format json.RawMessage `json:"format"`
	} `json:"text"`
	// Fields chat/completions understands as-is. Dropping them here made
	// prompt caching, service tier and attribution silently vanish when a
	// Responses-native client (Codex and friends) landed on a chat-only
	// upstream — the caller sends them on every turn.
	PromptCacheKey       string          `json:"prompt_cache_key"`
	PromptCacheRetention string          `json:"prompt_cache_retention"`
	ServiceTier          string          `json:"service_tier"`
	User                 string          `json:"user"`
	Metadata             json.RawMessage `json:"metadata"`
	// prompt_cache_options is a structured cache hint some OpenAI-compatible
	// clients send instead of the flat prompt_cache_retention field. Only the
	// subset chat/completions can express (a retention/TTL) is honored; the rest
	// (explicit mode, prewarm, breakpoints, comparison ids) has no chat upstream
	// equivalent and is ignored rather than forwarded half-way.
	PromptCacheOptions json.RawMessage `json:"prompt_cache_options"`
}

type responsesTool struct {
	Strict      *bool           `json:"strict"`
	Type        string          `json:"type"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}

// inputItem is one entry of the Responses "input" array.
type inputItem struct {
	Arguments *string         `json:"arguments"`
	Input     *string         `json:"input"`
	Type      string          `json:"type"`
	Role      string          `json:"role"`
	Content   json.RawMessage `json:"content"`
	Name      string          `json:"name"`
	CallID    string          `json:"call_id"`
	Output    responsesOutput `json:"output"`
}

// responsesOutput is the output payload of a *_call_output input item. The
// Responses API accepts either a plain string or an array of content parts;
// newer clients use the array form. Chat tool messages only carry text, so
// text parts are concatenated and non-text parts are skipped.
type responsesOutput string

func (o *responsesOutput) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*o = ""
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*o = responsesOutput(s)
		return nil
	}
	var parts []struct {
		Type    string `json:"type"`
		Text    string `json:"text"`
		Refusal string `json:"refusal"`
	}
	if err := json.Unmarshal(trimmed, &parts); err != nil {
		// Unexpected shape (for example an object): keep the raw JSON rather
		// than rejecting the whole request.
		*o = responsesOutput(string(trimmed))
		return nil
	}
	var b strings.Builder
	for _, part := range parts {
		switch part.Type {
		case "input_text", "text", "output_text":
			b.WriteString(part.Text)
		case "refusal":
			b.WriteString(part.Refusal)
		}
	}
	*o = responsesOutput(b.String())
	return nil
}

type inputPart struct {
	Type     string `json:"type"`
	Text     string `json:"text"`
	ImageURL string `json:"image_url"`
	Detail   string `json:"detail"`
	Refusal  string `json:"refusal"`
}

// ResponsesToChat converts a /v1/responses request into a chat/completions
// request. The translated body always carries stream_options.include_usage on
// streams so the gateway can meter tokens without buffering.
//
// It refuses what a chat upstream genuinely cannot express: a stored
// conversation (previous_response_id / conversation) or background execution,
// because that state lives on the upstream that produced it and the gateway
// cannot reconstruct it. Callers that can degrade should use
// ResponsesToChatReport, which reports the server-side tools it had to drop
// instead of failing the whole request.
func ResponsesToChat(body []byte) ([]byte, error) {
	converted, _, err := ResponsesToChatReport(body)
	return converted, err
}

// ResponsesToChatReport is ResponsesToChat plus the list of tools it dropped,
// formatted for a header or a log line.
//
// Dropping is the honest choice for a chat-only upstream: a server-side tool
// (web_search, file_search, mcp, ...) has no chat/completions equivalent, so the
// request cannot be forwarded with it. Refusing the whole request would be worse
// — the caller then gets nothing at all, and a coding agent's default toolset
// makes that the common case rather than the exception (Codex 0.155.1 sends
// web_search plus a namespace tool alongside its function tools, so every turn
// would fail). The drop is reported instead, and the caller surfaces it.
func ResponsesToChatReport(body []byte) ([]byte, []string, error) {
	var req responsesRequest
	if err := json.Unmarshal(body, &req); err != nil || strings.TrimSpace(req.Model) == "" {
		return nil, nil, fmt.Errorf("responses: invalid request (model required)")
	}
	if req.PreviousResponseID != "" || req.Background || (len(req.Conversation) > 0 && string(req.Conversation) != "null") {
		return nil, nil, fmt.Errorf("%w: stored conversation and background execution require a native Responses upstream", ErrUnsupportedFeature)
	}
	// Keep function tools and custom (freeform) tools; note the rest. A forced
	// tool_choice naming a dropped tool cannot be honoured, and that one IS
	// refused: the request would reach the upstream asking for a tool it does
	// not have. Custom tools are rewritten into single-string chat functions
	// by responsesToolsToChat and restored as custom_tool_call items on the
	// way back (see ResponsesCustomToolNames).
	tools := make([]responsesTool, 0, len(req.Tools))
	var dropped []string
	for _, tool := range req.Tools {
		if (tool.Type == "function" || tool.Type == "custom") && strings.TrimSpace(tool.Name) != "" {
			tools = append(tools, tool)
			continue
		}
		label := tool.Type
		if label == "" {
			label = "unknown"
		}
		if name := strings.TrimSpace(tool.Name); name != "" {
			label += ":" + name
		}
		dropped = append(dropped, label)
	}
	if len(dropped) > 0 && toolChoiceNamesDropped(req.ToolChoice, dropped) {
		return nil, nil, fmt.Errorf("%w: tool_choice forces a tool that only a native Responses upstream can run", ErrUnsupportedFeature)
	}
	messages := make([]chatConvMessage, 0, 4)
	if instructions, ok := stringOrEmpty(req.Instructions); ok && strings.TrimSpace(instructions) != "" {
		messages = append(messages, chatConvMessage{Role: "system", Content: instructions})
	}
	if len(req.Input) > 0 && string(req.Input) != "null" {
		converted, err := responsesInputToMessages(req.Input)
		if err != nil {
			return nil, nil, err
		}
		messages = append(messages, converted...)
	}
	if len(messages) == 0 {
		return nil, nil, errors.New("responses: input is required")
	}

	out := map[string]any{
		"model":    req.Model,
		"messages": messages,
		"stream":   req.Stream,
	}
	if req.MaxOutputTokens != nil {
		out["max_tokens"] = *req.MaxOutputTokens
	}
	if req.Temperature != nil {
		out["temperature"] = *req.Temperature
	}
	if req.TopP != nil {
		out["top_p"] = *req.TopP
	}
	if len(req.Stop) > 0 && string(req.Stop) != "null" {
		out["stop"] = json.RawMessage(req.Stop)
	}
	if len(tools) > 0 {
		out["tools"] = responsesToolsToChat(tools)
	}
	if len(req.ToolChoice) > 0 && string(req.ToolChoice) != "null" {
		choice, err := responsesToolChoiceToChat(req.ToolChoice)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: invalid tool_choice", ErrUnsupportedFeature)
		}
		out["tool_choice"] = choice
	}
	if req.ParallelCalls != nil {
		out["parallel_tool_calls"] = *req.ParallelCalls
	}
	if req.Reasoning != nil {
		if effort := strings.TrimSpace(req.Reasoning.Effort); effort != "" {
			out["reasoning_effort"] = effort
		}
	}
	if req.Text != nil && len(req.Text.Format) > 0 && string(req.Text.Format) != "null" {
		if format, ok := responsesTextFormat(req.Text.Format); ok {
			out["response_format"] = format
		}
	}
	// Forward the cache/tier/attribution hints that chat/completions also
	// accepts (empty values are omitted so strict upstreams never see nulls).
	if key := strings.TrimSpace(req.PromptCacheKey); key != "" {
		out["prompt_cache_key"] = key
	}
	retention := strings.TrimSpace(req.PromptCacheRetention)
	if retention == "" {
		retention = responsesCacheOptionsRetention(req.PromptCacheOptions)
	}
	if retention != "" {
		out["prompt_cache_retention"] = retention
	}
	if tier := strings.TrimSpace(req.ServiceTier); tier != "" {
		out["service_tier"] = tier
	}
	if user := strings.TrimSpace(req.User); user != "" {
		out["user"] = user
	}
	if len(req.Metadata) > 0 && string(req.Metadata) != "null" {
		out["metadata"] = json.RawMessage(req.Metadata)
	}
	if req.Stream {
		out["stream_options"] = map[string]any{"include_usage": true}
	}
	encoded, err := json.Marshal(out)
	if err != nil {
		return nil, nil, fmt.Errorf("responses: encode chat body: %w", err)
	}
	return encoded, dropped, nil
}

// responsesCacheOptionsRetention extracts a chat/completions-compatible
// prompt_cache_retention from a structured prompt_cache_options object. Only
// values chat understands are returned ("24h" and "in_memory"); a numeric or
// string TTL of at least 24h maps to "24h". Explicit mode, sub-day TTLs,
// prewarm, breakpoints and comparison ids are not expressible on a chat
// upstream and are dropped rather than forwarded half-way.
func responsesCacheOptionsRetention(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var opts struct {
		Retention string          `json:"retention"`
		TTL       json.RawMessage `json:"ttl"`
	}
	if err := json.Unmarshal(raw, &opts); err != nil {
		return ""
	}
	if r := normalizeChatRetention(opts.Retention); r != "" {
		return r
	}
	if len(opts.TTL) == 0 || string(opts.TTL) == "null" {
		return ""
	}
	var ttl string
	if err := json.Unmarshal(opts.TTL, &ttl); err == nil {
		return normalizeChatRetention(ttl)
	}
	var secs int
	if err := json.Unmarshal(opts.TTL, &secs); err == nil && secs >= 86400 {
		return "24h"
	}
	return ""
}

// normalizeChatRetention maps cache retention spellings onto the two values the
// chat/completions prompt_cache_retention field accepts, or "" when the value
// has no chat-compatible equivalent.
func normalizeChatRetention(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "24h":
		return "24h"
	case "in_memory", "in-memory", "inmemory":
		return "in_memory"
	default:
		return ""
	}
}

// toolChoiceNamesDropped reports whether tool_choice forces one of the tools the
// conversion had to drop.
func toolChoiceNamesDropped(raw json.RawMessage, dropped []string) bool {
	if len(raw) == 0 || string(raw) == "null" {
		return false
	}
	var choice struct {
		Name string `json:"name"`
	}
	if err := json.Unmarshal(raw, &choice); err != nil || strings.TrimSpace(choice.Name) == "" {
		return false
	}
	for _, label := range dropped {
		if strings.HasSuffix(label, ":"+choice.Name) {
			return true
		}
	}
	return false
}

// appendAssistantToolCall folds a tool call into the preceding assistant turn
// (typically the prose message it belongs to) when there is one. Chat
// upstreams want one assistant tool_calls message followed directly by the
// matching tool messages, so separate function_call items in Responses input
// must collapse onto a single assistant message.
func appendAssistantToolCall(messages []chatConvMessage, call chatConvCall) []chatConvMessage {
	if n := len(messages); n > 0 && messages[n-1].Role == "assistant" {
		messages[n-1].ToolCalls = append(messages[n-1].ToolCalls, call)
		return messages
	}
	return append(messages, chatConvMessage{Role: "assistant", ToolCalls: []chatConvCall{call}})
}

// responsesInputToMessages maps the Responses input (a string or an array of
// input items) onto chat messages. Function-call round-trips are preserved.
func responsesInputToMessages(raw json.RawMessage) ([]chatConvMessage, error) {
	raw = json.RawMessage(strings.TrimSpace(string(raw)))
	if len(raw) == 0 || string(raw) == "null" {
		return nil, errors.New("responses: input is required")
	}
	if raw[0] == '"' {
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return nil, errors.New("responses: invalid string input")
		}
		return []chatConvMessage{{Role: "user", Content: text}}, nil
	}
	var items []inputItem
	if err := json.Unmarshal(raw, &items); err != nil || items == nil {
		return nil, errors.New("responses: invalid input array")
	}
	messages := make([]chatConvMessage, 0, len(items))
	for _, item := range items {
		switch item.Type {
		case "message", "":
			role := item.Role
			if role == "system" || role == "developer" {
				role = "system"
			} else if role != "assistant" && role != "tool" {
				role = "user"
			}
			text, err := inputContentText(item.Content)
			if err != nil {
				return nil, err
			}
			entry := chatConvMessage{Role: role, Content: text}
			if role == "tool" {
				entry.ToolCallID = item.CallID
			}
			messages = append(messages, entry)
		case "function_call":
			arguments := "{}"
			if item.Arguments != nil {
				arguments = *item.Arguments
			} else if trimmed := strings.TrimSpace(string(item.Output)); trimmed != "" && strings.HasPrefix(trimmed, "{") {
				arguments = trimmed
			} else if trimmed != "" {
				arguments = `{"result":` + strconvQuote(trimmed) + `}`
			}
			call := chatConvCall{ID: item.CallID, Type: "function"}
			call.Function.Name = item.Name
			call.Function.Arguments = arguments
			// Parallel calls arrive as separate function_call items. Chat
			// upstreams require one assistant tool_calls message followed
			// directly by the matching tool messages: emitting one assistant
			// message per call leaves the first tool_calls turn followed by
			// another assistant message (400), and after Anthropic
			// translation it becomes a tool_use with no tool_result right
			// after it. Fold the call into the preceding assistant turn
			// (typically the prose message it belongs to) when there is one.
			messages = appendAssistantToolCall(messages, call)
		case "custom_tool_call":
			input := ""
			if item.Input != nil {
				input = *item.Input
			}
			arguments, err := json.Marshal(map[string]string{"input": input})
			if err != nil {
				return nil, fmt.Errorf("responses: encode custom tool call: %w", err)
			}
			call := chatConvCall{ID: item.CallID, Type: "function"}
			call.Function.Name = item.Name
			call.Function.Arguments = string(arguments)
			messages = appendAssistantToolCall(messages, call)
		case "function_call_output", "custom_tool_call_output":
			messages = append(messages, chatConvMessage{Role: "tool", Content: string(item.Output), ToolCallID: item.CallID})
		case "reasoning":
			// Reasoning/summary items carry no direct chat equivalent; skip
			// them instead of failing the request.
		default:
			return nil, fmt.Errorf("%w: input item %q", ErrUnsupportedFeature, item.Type)
		}
	}
	if len(messages) == 0 {
		return nil, errors.New("responses: input has no translatable content")
	}
	return messages, nil
}

func strconvQuote(value string) string {
	encoded, _ := json.Marshal(value)
	return string(encoded)
}

// inputContentText flattens a message item's content (string or part array)
// into plain text. Image parts are dropped (chat upstreams cannot be assumed
// to accept them under translation); empty text still yields a valid message.
func inputContentText(raw json.RawMessage) (any, error) {
	raw = json.RawMessage(strings.TrimSpace(string(raw)))
	if len(raw) == 0 || string(raw) == "null" {
		return "", nil
	}
	if raw[0] == '"' {
		var text string
		if err := json.Unmarshal(raw, &text); err != nil {
			return "", errors.New("responses: invalid message content")
		}
		return text, nil
	}
	var parts []inputPart
	if err := json.Unmarshal(raw, &parts); err != nil {
		return "", errors.New("responses: invalid message content parts")
	}
	var builder strings.Builder
	var content []map[string]any
	hasImage := false
	for _, part := range parts {
		switch part.Type {
		case "input_text", "text", "output_text":
			builder.WriteString(part.Text)
			// Skip empty text so strict upstreams (Anthropic: "text content
			// blocks must be non-empty") never receive a {"type":"text","text":""}.
			if part.Text != "" {
				content = append(content, map[string]any{"type": "text", "text": part.Text})
			}
		case "refusal":
			builder.WriteString(part.Refusal)
			if part.Refusal != "" {
				content = append(content, map[string]any{"type": "text", "text": part.Refusal})
			}
		case "input_image":
			if part.ImageURL == "" {
				return nil, fmt.Errorf("%w: image file IDs require a native Responses upstream", ErrUnsupportedFeature)
			}
			image := map[string]any{"url": part.ImageURL}
			if part.Detail != "" {
				image["detail"] = part.Detail
			}
			content = append(content, map[string]any{"type": "image_url", "image_url": image})
			hasImage = true
		default:
			return nil, fmt.Errorf("%w: input content %q", ErrUnsupportedFeature, part.Type)
		}
	}
	if hasImage {
		return content, nil
	}
	return builder.String(), nil
}

// customToolInputHint is appended to a custom tool's description when it is
// wrapped as a chat function so the model knows to put the freeform input in
// the wrapper's single string argument.
const customToolInputHint = `Pass the complete raw input for this tool in the single string argument "input".`

// ResponsesCustomToolNames returns the names of Responses "custom" (freeform)
// tools declared in a /v1/responses request body. The proxy uses this set to
// restore function calls for those tools back into custom_tool_call items
// once the response has travelled through the chat pivot.
func ResponsesCustomToolNames(body []byte) map[string]bool {
	var req struct {
		Tools []responsesTool `json:"tools"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		return nil
	}
	var names map[string]bool
	for _, tool := range req.Tools {
		if tool.Type != "custom" {
			continue
		}
		if name := strings.TrimSpace(tool.Name); name != "" {
			if names == nil {
				names = make(map[string]bool, 1)
			}
			names[name] = true
		}
	}
	return names
}

func customToolChatDescription(description string) string {
	description = strings.TrimSpace(description)
	if description == "" {
		return customToolInputHint
	}
	return description + "\n\n" + customToolInputHint
}

func customToolChatParameters() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"input": map[string]any{
				"type":        "string",
				"description": "The raw, unmodified input for the tool.",
			},
		},
		"required": []string{"input"},
	}
}

// customToolInput extracts the freeform input from the JSON arguments of the
// wrapper chat function. A plain JSON string or anything unrecognisable falls
// back to the raw arguments so upstream quirks do not lose the payload.
func customToolInput(arguments string) string {
	var wrapper struct {
		Input *string `json:"input"`
	}
	if err := json.Unmarshal([]byte(arguments), &wrapper); err == nil && wrapper.Input != nil {
		return *wrapper.Input
	}
	var text string
	if err := json.Unmarshal([]byte(arguments), &text); err == nil {
		return text
	}
	return arguments
}

func responsesToolsToChat(tools []responsesTool) []map[string]any {
	out := make([]map[string]any, 0, len(tools))
	for _, tool := range tools {
		name := strings.TrimSpace(tool.Name)
		if name == "" {
			continue
		}
		switch tool.Type {
		case "function":
			function := map[string]any{"name": tool.Name}
			if tool.Strict != nil {
				function["strict"] = *tool.Strict
			}
			if strings.TrimSpace(tool.Description) != "" {
				function["description"] = tool.Description
			}
			if len(tool.Parameters) > 0 && string(tool.Parameters) != "null" {
				function["parameters"] = json.RawMessage(tool.Parameters)
			}
			out = append(out, map[string]any{"type": "function", "function": function})
		case "custom":
			// Chat upstreams have no freeform tool type. Wrap the custom tool
			// as a function with one string argument and unwrap it again on
			// the response side.
			function := map[string]any{
				"name":        name,
				"description": customToolChatDescription(tool.Description),
				"parameters":  customToolChatParameters(),
			}
			out = append(out, map[string]any{"type": "function", "function": function})
		}
	}
	return out
}

// responsesToolChoiceToChat maps the Responses tool_choice union onto the chat
// one. Both unions share the string forms; the function spec moves under
// "function" in chat.
func responsesToolChoiceToChat(raw json.RawMessage) (any, error) {
	trimmed := json.RawMessage(strings.TrimSpace(string(raw)))
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil, errors.New("responses: empty tool_choice")
	}
	if trimmed[0] == '"' {
		var choice string
		if err := json.Unmarshal(trimmed, &choice); err != nil {
			return nil, err
		}
		return choice, nil
	}
	var spec struct {
		Type string `json:"type"`
		Name string `json:"name"`
	}
	if err := json.Unmarshal(trimmed, &spec); err != nil {
		return nil, err
	}
	if (spec.Type != "function" && spec.Type != "custom") || strings.TrimSpace(spec.Name) == "" {
		return nil, errors.New("responses: unsupported tool_choice")
	}
	return map[string]any{"type": "function", "function": map[string]any{"name": spec.Name}}, nil
}

// responsesTextFormat maps the Responses text.format union onto the chat
// response_format union. ok=false for formats with no chat equivalent
// ("text" — the chat default).
func responsesTextFormat(raw json.RawMessage) (any, bool) {
	var format struct {
		Type   string          `json:"type"`
		Name   string          `json:"name"`
		Schema json.RawMessage `json:"schema"`
		Strict *bool           `json:"strict"`
	}
	if err := json.Unmarshal(raw, &format); err != nil {
		return nil, false
	}
	switch format.Type {
	case "json_object":
		return map[string]any{"type": "json_object"}, true
	case "json_schema":
		schema := map[string]any{}
		if strings.TrimSpace(format.Name) != "" {
			schema["name"] = format.Name
		}
		if len(format.Schema) > 0 && string(format.Schema) != "null" {
			schema["schema"] = json.RawMessage(format.Schema)
		}
		if format.Strict != nil {
			schema["strict"] = *format.Strict
		}
		return map[string]any{"type": "json_schema", "json_schema": schema}, true
	default:
		return nil, false
	}
}

// chatCompletionResponse is the subset of the chat response the Responses
// translator reads.
type chatCompletionResponse struct {
	ID      string `json:"id"`
	Created int64  `json:"created"`
	Model   string `json:"model"`
	Choices []struct {
		Index        int             `json:"index"`
		FinishReason string          `json:"finish_reason"`
		Message      chatConvMessage `json:"message"`
	} `json:"choices"`
	Usage json.RawMessage `json:"usage"`
	Error json.RawMessage `json:"error"`
}

// ChatToResponses converts a chat completion response into the Responses
// response document. Tool calls become function_call output items; usage is
// mirrored under both the standard and metering-readable keys.
func ChatToResponses(chatBody []byte) ([]byte, error) {
	return ChatToResponsesWithCustomTools(chatBody, nil)
}

// ChatToResponsesWithCustomTools is ChatToResponses with the request's
// Responses custom (freeform) tool names: a chat function call for one of
// those names is emitted back as a custom_tool_call item whose input is the
// freeform text carried in the wrapper function's "input" argument.
func ChatToResponsesWithCustomTools(chatBody []byte, customTools map[string]bool) ([]byte, error) {
	var chat chatCompletionResponse
	if err := json.Unmarshal(chatBody, &chat); err != nil {
		return nil, fmt.Errorf("responses: decode chat response: %w", err)
	}
	status := "completed"
	incompleteReason := ""
	if len(chat.Choices) > 0 {
		status, incompleteReason = responsesFinishStatus(chat.Choices[0].FinishReason)
	}
	// Output items share the response's terminal status (OpenAI marks the
	// items of an incomplete response "incomplete" too).
	itemStatus := status
	output := make([]any, 0, 2)
	for _, choice := range chat.Choices {
		message := choice.Message
		reasoning := strings.TrimSpace(message.ReasoningContent)
		if reasoning == "" {
			reasoning = strings.TrimSpace(message.Reasoning)
		}
		if reasoning != "" {
			output = append(output, map[string]any{
				"id":   "rs_" + hex.EncodeToString(randomIDBytes(12)),
				"type": "reasoning",
				"summary": []any{map[string]any{
					"type": "summary_text",
					"text": reasoning,
				}},
			})
		}
		text := messageContent(message.Content)
		refusal := message.Refusal
		if len(message.ToolCalls) > 0 {
			// A chat turn may carry both prose and tool calls; keep the prose
			// as a message item instead of dropping it with the early
			// continue.
			if strings.TrimSpace(text) != "" || strings.TrimSpace(refusal) != "" {
				output = append(output, map[string]any{
					"id":      "msg_" + hex.EncodeToString(randomIDBytes(12)),
					"type":    "message",
					"status":  itemStatus,
					"role":    "assistant",
					"content": assistantMessageContent(text, refusal),
				})
			}
			for _, call := range message.ToolCalls {
				call.ID = strings.TrimSpace(call.ID)
				if call.ID == "" {
					call.ID = "fc_" + hex.EncodeToString(randomIDBytes(12))
				}
				if customTools[strings.TrimSpace(call.Function.Name)] {
					output = append(output, map[string]any{
						"id":      call.ID,
						"call_id": call.ID,
						"type":    "custom_tool_call",
						"name":    call.Function.Name,
						"input":   customToolInput(call.Function.Arguments),
						"status":  itemStatus,
					})
					continue
				}
				output = append(output, map[string]any{
					"id":        call.ID,
					"call_id":   call.ID,
					"type":      "function_call",
					"name":      call.Function.Name,
					"arguments": call.Function.Arguments,
					"status":    itemStatus,
				})
			}
			continue
		}
		output = append(output, map[string]any{
			"id":      "msg_" + hex.EncodeToString(randomIDBytes(12)),
			"type":    "message",
			"status":  itemStatus,
			"role":    "assistant",
			"content": assistantMessageContent(text, refusal),
		})
	}
	if len(output) == 0 {
		output = append(output, map[string]any{
			"id":     "msg_" + hex.EncodeToString(randomIDBytes(12)),
			"type":   "message",
			"status": itemStatus,
			"role":   "assistant",
			"content": []any{map[string]any{
				"type":        "output_text",
				"text":        "",
				"annotations": []any{},
			}},
		})
	}
	var usage map[string]any
	if len(chat.Usage) > 0 && string(chat.Usage) != "null" {
		var raw map[string]any
		if err := json.Unmarshal(chat.Usage, &raw); err == nil {
			usage = chatUsageToResponsesUsage(raw)
		}
	}
	response := map[string]any{
		"id":         "resp_" + hex.EncodeToString(randomIDBytes(16)),
		"object":     "response",
		"created_at": chat.Created,
		"status":     status,
		"model":      chat.Model,
		"output":     output,
	}
	if incompleteReason != "" {
		response["incomplete_details"] = map[string]any{"reason": incompleteReason}
	}
	if usage != nil {
		response["usage"] = usage
	}
	if len(chat.Error) > 0 && string(chat.Error) != "null" {
		response["error"] = json.RawMessage(chat.Error)
	}
	encoded, err := json.Marshal(response)
	if err != nil {
		return nil, fmt.Errorf("responses: encode response: %w", err)
	}
	return encoded, nil
}

// chatUsageToResponsesUsage converts a chat-completions usage object into the
// Responses shape: input_tokens/output_tokens/total_tokens plus the *_details
// blocks (cached prompt tokens, reasoning tokens). Non-stream and stream had
// diverged: the stream path passed prompt_tokens/completion_tokens through
// verbatim and dropped the details, so Responses clients lost the cache and
// reasoning breakdown on every streamed reply.
func chatUsageToResponsesUsage(raw map[string]any) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	input := intFromAny(raw["prompt_tokens"])
	if _, ok := raw["input_tokens"]; ok {
		input = intFromAny(raw["input_tokens"])
	}
	output := intFromAny(raw["completion_tokens"])
	if _, ok := raw["output_tokens"]; ok {
		output = intFromAny(raw["output_tokens"])
	}
	total := intFromAny(raw["total_tokens"])
	if total <= 0 {
		total = input + output
	}
	usage := map[string]any{
		"input_tokens":  input,
		"output_tokens": output,
		"total_tokens":  total,
	}
	cached := 0
	if d, ok := raw["prompt_tokens_details"].(map[string]any); ok {
		cached = intFromAny(d["cached_tokens"])
	} else if d, ok := raw["input_tokens_details"].(map[string]any); ok {
		cached = intFromAny(d["cached_tokens"])
	}
	if cached > 0 {
		usage["input_tokens_details"] = map[string]any{"cached_tokens": cached}
		// Metering alias: the gateway usage tee reads cached reads under
		// prompt_tokens_details.cached_tokens.
		usage["prompt_tokens_details"] = map[string]any{"cached_tokens": cached}
	}
	reasoning := 0
	if d, ok := raw["completion_tokens_details"].(map[string]any); ok {
		reasoning = intFromAny(d["reasoning_tokens"])
	} else if d, ok := raw["output_tokens_details"].(map[string]any); ok {
		reasoning = intFromAny(d["reasoning_tokens"])
	}
	if reasoning > 0 {
		usage["output_tokens_details"] = map[string]any{"reasoning_tokens": reasoning}
	}
	return usage
}

// responsesFinishStatus maps a chat finish_reason onto the Responses terminal
// state. "length" and "content_filter" end the response as incomplete (with
// the documented incomplete_details reason) rather than completed, so clients
// know the answer was cut off (e.g. truncated tool-call arguments) and can
// retry or continue instead of treating it as a finished answer.
func responsesFinishStatus(finishReason string) (status, incompleteReason string) {
	switch strings.TrimSpace(finishReason) {
	case "length":
		return "incomplete", "max_output_tokens"
	case "content_filter":
		return "incomplete", "content_filter"
	default:
		return "completed", ""
	}
}

func randomIDBytes(n int) []byte {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		for i := range buf {
			buf[i] = byte(time.Now().UnixNano() >> (i % 8 * 8))
		}
	}
	return buf
}

// assistantMessageContent builds the Responses message content array from a
// chat completion message. A non-empty chat `refusal` maps to a refusal
// content part (the shape Responses clients render as a declined answer);
// otherwise the text becomes the usual output_text part.
func assistantMessageContent(text, refusal string) []any {
	if strings.TrimSpace(refusal) != "" {
		return []any{map[string]any{"type": "refusal", "refusal": refusal}}
	}
	return []any{map[string]any{
		"type":        "output_text",
		"text":        text,
		"annotations": []any{},
	}}
}

func messageContent(content any) string {
	switch value := content.(type) {
	case string:
		return value
	case nil:
		return ""
	case []any:
		var builder strings.Builder
		for _, part := range value {
			if text, ok := part.(string); ok {
				builder.WriteString(text)
			}
		}
		return builder.String()
	default:
		return ""
	}
}

func stringOrEmpty(value any) (string, bool) {
	switch typed := value.(type) {
	case string:
		return typed, true
	default:
		return "", false
	}
}
