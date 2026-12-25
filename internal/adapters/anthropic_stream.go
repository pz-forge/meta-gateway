package adapters

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
)

// AnthropicToOpenAIStream converts Anthropic Messages SSE into OpenAI
// chat.completion.chunk SSE so OpenAI-compatible clients can stream through
// Anthropic-family channels.
type AnthropicToOpenAIStream struct {
	streamSource
	frames sseFrameReader

	// pending holds already-formatted OpenAI SSE bytes ready to return.
	pending bytes.Buffer

	messageID string
	model     string
	created   int64
	roleSent  bool
	done      bool
	sourceErr error
	// sawFinish records that the upstream declared the turn complete
	// (stop_reason, message_stop or [DONE]) before EOF. Without it the EOF
	// path must not emit [DONE]: faking completion hid truncated streams from
	// retrying clients (and marked the request ok).
	sawFinish bool

	// tools maps an Anthropic content-block index onto the OpenAI tool_calls
	// index its arguments belong to. Without the content_block_start that
	// registers it, streamed tool input has nowhere to go.
	tools         map[int]int
	nextToolIndex int
	// toolArgSeen records which OpenAI tool_calls index has had any argument
	// bytes emitted. A tool that calls with no arguments at all never emits an
	// input_json_delta, so for those we must synthesize an empty "{}" object on
	// content_block_stop — otherwise clients see a function whose arguments is
	// the empty string, which is not valid JSON and breaks argument parsing.
	toolArgSeen map[int]bool

	// input usage announced on message_start (Anthropic puts input_tokens and
	// cache counts there, then sends output_tokens alone on message_delta).
	// Remembered so the terminal chunk still reports prompt_tokens/total_tokens
	// to OpenAI clients instead of zeros.
	promptTokens        int
	cacheReadTokens     int
	cacheCreationTokens int
}

// NewAnthropicToOpenAIStream wraps an Anthropic SSE body.
func NewAnthropicToOpenAIStream(source io.ReadCloser) *AnthropicToOpenAIStream {
	return &AnthropicToOpenAIStream{
		streamSource: newStreamSource(source),
		frames:       newSSEFrameReader(source, true),
		created:      time.Now().Unix(),
	}
}

func (s *AnthropicToOpenAIStream) Read(p []byte) (int, error) {
	for s.pending.Len() == 0 && !s.done && s.sourceErr == nil {
		if err := s.pullEvent(); err != nil {
			s.sourceErr = err
			break
		}
	}
	if s.pending.Len() > 0 {
		n, _ := s.pending.Read(p)
		if s.pending.Len() == 0 && s.done {
			return n, io.EOF
		}
		return n, nil
	}
	if s.sourceErr != nil {
		if s.sourceErr == io.EOF {
			if !s.done {
				if s.sawFinish {
					s.emitDone()
				}
				s.done = true
				if s.pending.Len() > 0 {
					n, _ := s.pending.Read(p)
					return n, nil
				}
			}
			return 0, io.EOF
		}
		return 0, s.sourceErr
	}
	return 0, io.EOF
}

func (s *AnthropicToOpenAIStream) pullEvent() error {
	event, data, err := s.frames.next()
	if err != nil {
		return err
	}
	s.handleEvent(event, data)
	return nil
}

func (s *AnthropicToOpenAIStream) handleEvent(eventType, data string) {
	data = strings.TrimSpace(data)
	if data == "" {
		return
	}
	if data == "[DONE]" {
		s.sawFinish = true
		return
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(data), &payload); err != nil {
		return
	}
	// Prefer explicit event: line; fall back to payload type.
	if eventType == "" {
		if typ, ok := payload["type"].(string); ok {
			eventType = typ
		}
	}
	switch eventType {
	case "message_start":
		s.onMessageStart(payload)
	case "content_block_start":
		s.onContentBlockStart(payload)
	case "content_block_delta":
		s.onContentBlockDelta(payload)
	case "content_block_stop":
		s.onContentBlockStop(payload)
	case "message_delta":
		s.onMessageDelta(payload)
	case "message_stop":
		s.sawFinish = true
		s.emitDone()
		s.done = true
	case "error":
		s.onError(payload)
	case "ping":
		// keepalive
	default:
		// Some hosts only send data without event lines; try type inside.
		if typ, ok := payload["type"].(string); ok && typ != eventType {
			s.handleEvent(typ, data)
		}
	}
}

func (s *AnthropicToOpenAIStream) onMessageStart(payload map[string]any) {
	message, _ := payload["message"].(map[string]any)
	if message == nil {
		return
	}
	if id, ok := message["id"].(string); ok {
		s.messageID = id
	}
	if model, ok := message["model"].(string); ok {
		s.model = model
	}
	if s.messageID == "" {
		s.messageID = fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano())
	}
	// Emit role-only first chunk (OpenAI convention). Anthropic may place the
	// input-token count on message_start and output-token count on message_delta;
	// preserve the former so the usage tee can merge both snapshots.
	var usage map[string]any
	if rawUsage, ok := message["usage"].(map[string]any); ok {
		if prompt := intFromAny(rawUsage["input_tokens"]); prompt > 0 {
			s.promptTokens = prompt
			usage = map[string]any{"prompt_tokens": prompt}
		}
		if cached := intFromAny(rawUsage["cache_read_input_tokens"]); cached > 0 {
			s.cacheReadTokens = cached
			if usage == nil {
				usage = map[string]any{}
			}
			usage["cache_read_tokens"] = cached
		}
		if created := intFromAny(rawUsage["cache_creation_input_tokens"]); created > 0 {
			s.cacheCreationTokens = created
			if usage == nil {
				usage = map[string]any{}
			}
			usage["cache_creation_tokens"] = created
		}
	}
	if !s.roleSent {
		s.roleSent = true
		s.writeChunk(map[string]any{
			"role": "assistant",
		}, nil, usage)
	}
}

// onContentBlockStart registers a tool_use block and opens its tool_calls
// entry in the OpenAI stream. Text blocks need no opener: their deltas carry
// the content directly.
func (s *AnthropicToOpenAIStream) onContentBlockStart(payload map[string]any) {
	block, _ := payload["content_block"].(map[string]any)
	if block == nil {
		return
	}
	if blockType, _ := block["type"].(string); blockType != "tool_use" {
		return
	}
	index := intFromAny(payload["index"])
	toolIndex := s.nextToolIndex
	s.nextToolIndex++
	if s.tools == nil {
		s.tools = map[int]int{}
	}
	s.tools[index] = toolIndex
	id, _ := block["id"].(string)
	name, _ := block["name"].(string)
	// Anthropic normally opens tool_use with an empty input object and streams
	// the arguments as input_json_delta frames. Some upstreams instead put the
	// complete input straight into content_block_start and never send a
	// delta; forward that initial input so the call does not lose arguments.
	arguments := ""
	if input, ok := block["input"]; ok && input != nil {
		if object, isObject := input.(map[string]any); !isObject || len(object) > 0 {
			if encoded, err := json.Marshal(input); err == nil && string(encoded) != "null" {
				arguments = string(encoded)
			}
		}
	}
	if s.toolArgSeen == nil {
		s.toolArgSeen = map[int]bool{}
	}
	if arguments != "" {
		s.toolArgSeen[toolIndex] = true
	}
	s.writeChunk(map[string]any{
		"tool_calls": []any{map[string]any{
			"index": toolIndex,
			"id":    id,
			"type":  "function",
			"function": map[string]any{
				"name":      name,
				"arguments": arguments,
			},
		}},
	}, nil, nil)
}

// onInputJSONDelta forwards streamed tool arguments as tool_calls fragments
// (the mirror of Anthropic's input_json_delta).
func (s *AnthropicToOpenAIStream) onInputJSONDelta(payload, delta map[string]any) {
	partial, _ := delta["partial_json"].(string)
	if partial == "" {
		return
	}
	toolIndex, ok := s.tools[intFromAny(payload["index"])]
	if !ok {
		return
	}
	if s.toolArgSeen == nil {
		s.toolArgSeen = map[int]bool{}
	}
	s.toolArgSeen[toolIndex] = true
	s.writeChunk(map[string]any{
		"tool_calls": []any{map[string]any{
			"index":    toolIndex,
			"function": map[string]any{"arguments": partial},
		}},
	}, nil, nil)
}

// onContentBlockStop finalizes a tool_use block. A tool that calls with no
// arguments never streams an input_json_delta, which leaves its OpenAI
// tool_calls entry with an empty arguments string — not valid JSON, and clients
// that json.Unmarshal the arguments then choke on a perfectly valid no-arg
// call (Anthropic represents it as "{}"). Synthesize that object here.
func (s *AnthropicToOpenAIStream) onContentBlockStop(payload map[string]any) {
	toolIndex, ok := s.tools[intFromAny(payload["index"])]
	if !ok || s.toolArgSeen[toolIndex] {
		return
	}
	s.toolArgSeen[toolIndex] = true
	s.writeChunk(map[string]any{
		"tool_calls": []any{map[string]any{
			"index":    toolIndex,
			"function": map[string]any{"arguments": "{}"},
		}},
	}, nil, nil)
}

func (s *AnthropicToOpenAIStream) onContentBlockDelta(payload map[string]any) {
	delta, _ := payload["delta"].(map[string]any)
	if delta == nil {
		return
	}
	deltaType, _ := delta["type"].(string)
	switch deltaType {
	case "input_json_delta":
		s.onInputJSONDelta(payload, delta)
		return
	case "thinking_delta":
		thinking, _ := delta["thinking"].(string)
		if thinking != "" {
			s.writeReasoningDelta(thinking)
		}
		return
	case "signature_delta", "citations_delta":
		// No OpenAI chat equivalent in this reshape.
		return
	}
	if deltaType == "text_delta" || deltaType == "" {
		text, _ := delta["text"].(string)
		if text == "" {
			return
		}
		if !s.roleSent {
			s.roleSent = true
			s.writeChunk(map[string]any{"role": "assistant", "content": text}, nil, nil)
			return
		}
		s.writeChunk(map[string]any{"content": text}, nil, nil)
	}
}

// writeReasoningDelta forwards Anthropic thinking text as OpenAI
// reasoning_content deltas (what reasoning-aware chat clients render).
// Thinking used to be dropped here, so every OpenAI client routed to an
// Anthropic channel silently lost the model's reasoning.
func (s *AnthropicToOpenAIStream) writeReasoningDelta(text string) {
	if !s.roleSent {
		s.roleSent = true
		s.writeChunk(map[string]any{"role": "assistant", "reasoning_content": text}, nil, nil)
		return
	}
	s.writeChunk(map[string]any{"reasoning_content": text}, nil, nil)
}

// onError turns an Anthropic SSE error event into an OpenAI-style error frame
// and ends the stream. The event used to be skipped, after which EOF emitted
// [DONE]: an upstream overload/rate-limit error read as a completed answer,
// so clients neither retried nor surfaced the failure.
func (s *AnthropicToOpenAIStream) onError(payload map[string]any) {
	detail, _ := payload["error"].(map[string]any)
	message, _ := detail["message"].(string)
	errType, _ := detail["type"].(string)
	if errType == "" {
		errType = "api_error"
	}
	if message == "" {
		message = "upstream anthropic stream error"
	}
	encoded, err := json.Marshal(map[string]any{
		"error": map[string]any{
			"message": message,
			"type":    errType,
			"code":    errType,
			"status":  502,
		},
	})
	if err == nil {
		s.pending.WriteString("data: ")
		s.pending.Write(encoded)
		s.pending.WriteString("\n\n")
	}
	s.done = true
}

func (s *AnthropicToOpenAIStream) onMessageDelta(payload map[string]any) {
	delta, _ := payload["delta"].(map[string]any)
	var finishReason any
	if delta != nil {
		if stop, ok := delta["stop_reason"].(string); ok && stop != "" {
			finishReason = mapAnthropicStopReason(stop)
			s.sawFinish = true
		}
	}
	var usage map[string]any
	if rawUsage, ok := payload["usage"].(map[string]any); ok {
		prompt := intFromAny(rawUsage["input_tokens"])
		if prompt == 0 {
			// Anthropic's message_delta normally carries output_tokens only;
			// fall back to the input side announced on message_start so the
			// final chunk does not report prompt_tokens:0 / omit total_tokens.
			prompt = s.promptTokens
		}
		completion := intFromAny(rawUsage["output_tokens"])
		usage = map[string]any{
			"prompt_tokens":     prompt,
			"completion_tokens": completion,
		}
		if prompt > 0 && completion > 0 {
			usage["total_tokens"] = prompt + completion
		}
		// Pass cache accounting through for downstream usage metering.
		cached := intFromAny(rawUsage["cache_read_input_tokens"])
		if cached == 0 {
			cached = s.cacheReadTokens
		}
		if cached > 0 {
			usage["cache_read_tokens"] = cached
		}
		created := intFromAny(rawUsage["cache_creation_input_tokens"])
		if created == 0 {
			created = s.cacheCreationTokens
		}
		if created > 0 {
			usage["cache_creation_tokens"] = created
		}
	}
	if finishReason != nil || usage != nil {
		s.writeChunk(map[string]any{}, finishReason, usage)
	}
}

func mapAnthropicStopReason(stop string) string {
	switch stop {
	case "max_tokens":
		return "length"
	case "tool_use":
		return "tool_calls"
	case "refusal":
		// Mirror of mapOpenAIStopReason's content_filter → refusal.
		return "content_filter"
	default:
		return "stop"
	}
}

func intFromAny(value any) int {
	switch typed := value.(type) {
	case float64:
		return int(typed)
	case int:
		return typed
	case int64:
		return int(typed)
	case json.Number:
		n, _ := typed.Int64()
		return int(n)
	default:
		return 0
	}
}

func (s *AnthropicToOpenAIStream) writeChunk(delta map[string]any, finishReason any, usage map[string]any) {
	if s.messageID == "" {
		s.messageID = fmt.Sprintf("chatcmpl-%d", time.Now().UnixNano())
	}
	chunk := map[string]any{
		"id":      s.messageID,
		"object":  "chat.completion.chunk",
		"created": s.created,
		"model":   s.model,
		"choices": []map[string]any{
			{
				"index":         0,
				"delta":         delta,
				"finish_reason": finishReason,
			},
		},
	}
	if usage != nil {
		chunk["usage"] = usage
	}
	encoded, err := json.Marshal(chunk)
	if err != nil {
		return
	}
	s.pending.WriteString("data: ")
	s.pending.Write(encoded)
	s.pending.WriteString("\n\n")
}

func (s *AnthropicToOpenAIStream) emitDone() {
	s.pending.WriteString("data: [DONE]\n\n")
}
