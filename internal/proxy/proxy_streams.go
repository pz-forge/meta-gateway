// Package proxy orchestrates routing, retries, upstream relay, and attempt logs.
package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/lan/meta-gateway/internal/relay"
)

// preserveReadLimit caps how many bytes preserve() buffers from an upstream
// response before handing the body back. Successful responses may legitimately
// be large (non-stream completions), so only error responses are capped to the
// error-text bound; the failure body is never surfaced whole to the client and
// only its leading text matters for retry classification.
const preserveErrorReadLimit = 64 * 1024

// preserveBodyReadLimit is the cap for non-error bodies that must be replayed,
// matching the historical relay bound.
const preserveBodyReadLimit = 10 * 1024 * 1024

func preserve(result *relay.Result) *relay.Result {
	if result == nil || result.Body == nil {
		return result
	}
	limit := int64(preserveBodyReadLimit)
	if result.StatusCode >= 400 {
		limit = preserveErrorReadLimit
	}
	body, err := io.ReadAll(io.LimitReader(result.Body, limit))
	// The original (possibly live) body is fully consumed; close it before
	// handing the replay buffer to the caller so the connection is released.
	_ = result.Body.Close()
	// Copy the whole result rather than rebuilding one field at a time. The
	// rebuild kept only the identity fields, silently dropping everything the
	// reader had learned about the call (FirstByteMs, MeteredUsage,
	// PromptEstimate, StreamAnomaly). That matters for the results preserve()
	// actually sees: a 2xx whose body died mid-stream is retryable, so it is held
	// as the last answer with its status intact — and if every later candidate
	// fails, that held copy is what the client gets. Dropping MeteredUsage there
	// would bill the call from the prompt estimate instead of the upstream's own
	// usage block, and dropping StreamAnomaly would hide that the stream was cut
	// by the duplicate-reasoning guard.
	replayed := *result
	if err != nil {
		replayed.Body = nil
		replayed.Err = fmt.Errorf("proxy: preserve upstream response: %w", err)
		return &replayed
	}
	replayed.Header = result.Header.Clone()
	replayed.Body = io.NopCloser(bytes.NewReader(body))
	return &replayed
}

// streamFirstByteTimeout bounds how long a 200 stream may stay silent before
// its first content. An upstream that answers 200 and then hangs (half-open
// connection) would otherwise pin the client forever with no data — this
// converts that into a retryable first-byte failure so the request can fail
// over to the next channel.
const streamFirstByteTimeout = 30 * time.Second

// streamIdleTimeout bounds the gap between bytes after a stream has started.
// Keepalive frames reset this naturally; a permanently stalled upstream does
// not hold a channel slot forever.
const streamIdleTimeout = 2 * time.Minute

// maxStreamFirstChunkBytes bounds how much of a stream prefix we buffer before
// committing the response to the client.
const maxStreamFirstChunkBytes = 256 * 1024

// nonStreamRequestTimeout caps the total duration of a non-streaming upstream
// attempt (request + full body read). Streaming requests are exempt.
const nonStreamRequestTimeout = 5 * time.Minute

// streamPrefixDecision is what the frame walk decided about a buffered SSE
// prefix.
type streamPrefixDecision int

const (
	// streamNeedMore: every frame so far is inconclusive (role header, usage
	// frames, keep-alive comments) — keep reading.
	streamNeedMore streamPrefixDecision = iota
	// streamCommit: real content (or a non-OpenAI shape we must not judge) —
	// safe to hand the prefix to the client.
	streamCommit
	// streamSilent: the stream ended (EOF or [DONE]) without ever carrying
	// content — a 200 the client would see as an empty answer.
	streamSilent
)

// classifyStreamFrames walks the COMPLETE SSE frames in prefix (the trailing
// partial frame is ignored — more data may still arrive for it) and reports
// commit/need-more/silent. Fail-open rules: non-JSON data frames and JSON
// without a choices array (e.g. Anthropic-shaped streams after translation)
// commit immediately — the gateway only judges shapes it understands.
func classifyStreamFrames(prefix []byte) streamPrefixDecision {
	normalized := bytes.ReplaceAll(prefix, []byte("\r\n"), []byte("\n"))
	frames := bytes.Split(normalized, []byte("\n\n"))
	if len(frames) > 0 {
		frames = frames[:len(frames)-1]
	}
	for _, frame := range frames {
		if decision, ok := classifySSEFrame(frame); ok {
			return decision
		}
	}
	return streamNeedMore
}

// classifySSEFrame judges one complete SSE frame. ok=false means the frame is
// inconclusive (keep-alive comment, role header, usage-only frame).
func classifySSEFrame(frame []byte) (streamPrefixDecision, bool) {
	for _, line := range bytes.Split(frame, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		if len(payload) == 0 {
			continue
		}
		if bytes.Equal(payload, []byte("[DONE]")) {
			return streamSilent, true
		}
		var probe struct {
			Choices *json.RawMessage `json:"choices"`
		}
		if err := json.Unmarshal(payload, &probe); err != nil {
			// Non-JSON data (raw bytes, exotic shapes) — commit, don't judge.
			return streamCommit, true
		}
		if probe.Choices == nil {
			// JSON without a choices array (non-OpenAI contract, e.g. the
			// Anthropic pivot) — never classify it; commit.
			return streamCommit, true
		}
		var frameBody struct {
			Choices []struct {
				Delta struct {
					Content          json.RawMessage   `json:"content"`
					Role             string            `json:"role"`
					ToolCalls        []json.RawMessage `json:"tool_calls"`
					FunctionCall     json.RawMessage   `json:"function_call"`
					ReasoningContent json.RawMessage   `json:"reasoning_content"`
					Reasoning        json.RawMessage   `json:"reasoning"`
					Refusal          json.RawMessage   `json:"refusal"`
					Audio            json.RawMessage   `json:"audio"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(payload, &frameBody); err != nil {
			return streamCommit, true
		}
		if len(frameBody.Choices) == 0 {
			continue // usage-only frame; keep reading
		}
		for _, choice := range frameBody.Choices {
			if jsonValuePresent(choice.Delta.Content) || len(choice.Delta.ToolCalls) > 0 ||
				jsonValuePresent(choice.Delta.FunctionCall) || jsonValuePresent(choice.Delta.ReasoningContent) ||
				jsonValuePresent(choice.Delta.Reasoning) || jsonValuePresent(choice.Delta.Refusal) ||
				jsonValuePresent(choice.Delta.Audio) {
				return streamCommit, true
			}
		}
		// Role-only header frame (or an empty delta): not evidence of content
		// either way — keep reading until real content or the stream ends.
	}
	return streamNeedMore, false
}

// peekStreamStart reads the leading frames of an upstream stream response
// until it can decide whether the 200 will deliver content. It returns the
// buffered prefix (to replay on commit) and whether the stream ended without
// content (silent failure — the client would see an empty answer).
func peekStreamStart(body io.Reader) (prefix []byte, silent bool, err error) {
	var buffered bytes.Buffer
	buffer := make([]byte, 4096)
	for {
		readN, readErr := body.Read(buffer)
		if readN > 0 {
			buffered.Write(buffer[:readN])
			if buffered.Len() >= maxStreamFirstChunkBytes {
				// Bounded fail-open: judge only what we understand.
				return buffered.Bytes(), false, nil
			}
			switch classifyStreamFrames(buffered.Bytes()) {
			case streamCommit:
				return buffered.Bytes(), false, nil
			case streamSilent:
				return buffered.Bytes(), true, nil
			}
		}
		if readErr != nil {
			if readErr == io.EOF && buffered.Len() > 0 {
				// Stream ended without any content frame — silent failure.
				return buffered.Bytes(), true, nil
			}
			return nil, false, readErr
		}
	}
}

// peekStreamStartWithTimeout bounds peekStreamStart: a 200 stream that never
// emits content (nor an end) is closed and reported as a first-byte timeout
// so the candidate loop can fail over. A cancelled request context ends the
// wait immediately: the client is gone, so holding the upstream connection for
// the rest of the first-byte budget (up to 30s, relaxed further for reasoning
// requests) only burns upstream capacity before the walk notices the
// cancellation anyway.
func peekStreamStartWithTimeout(ctx context.Context, body io.ReadCloser, timeout time.Duration) (prefix []byte, silent bool, err error) {
	type outcome struct {
		prefix []byte
		silent bool
		err    error
	}
	ch := make(chan outcome, 1)
	go func() {
		prefix, silent, err := peekStreamStart(body)
		ch <- outcome{prefix, silent, err}
	}()
	select {
	case res := <-ch:
		return res.prefix, res.silent, res.err
	case <-time.After(timeout):
		// Closing the body unblocks the pending Read (http guarantees this),
		// which releases the goroutine; the result is discarded.
		_ = body.Close()
		return nil, false, fmt.Errorf("first byte timeout after %s", timeout)
	case <-ctx.Done():
		_ = body.Close()
		return nil, false, ctx.Err()
	}
}

// isEmptyChatSuccess reports whether a 2xx non-streaming chat/completions
// body would hand the client an empty answer: no choices, every choice with
// an empty message, or a 2xx carrying an error object. A content_filter
// finish reason is a real answer and passes. Bodies that are empty, non-JSON,
// or lack a choices key (other endpoints/contracts) fail open.
func isEmptyChatSuccess(body []byte) bool {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return true
	}
	if !bytes.HasPrefix(trimmed, []byte("{")) {
		return false
	}
	var payload struct {
		Choices *json.RawMessage `json:"choices"`
		Error   json.RawMessage  `json:"error"`
	}
	if err := json.Unmarshal(trimmed, &payload); err != nil {
		return false
	}
	if len(payload.Error) > 0 && !bytes.Equal(bytes.TrimSpace(payload.Error), []byte("null")) {
		return true
	}
	if payload.Choices == nil {
		return false
	}
	var frame struct {
		Choices []struct {
			Message struct {
				Content          json.RawMessage   `json:"content"`
				ToolCalls        []json.RawMessage `json:"tool_calls"`
				FunctionCall     json.RawMessage   `json:"function_call"`
				ReasoningContent json.RawMessage   `json:"reasoning_content"`
				Refusal          json.RawMessage   `json:"refusal"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(trimmed, &frame); err != nil {
		return false
	}
	if len(frame.Choices) == 0 {
		return true
	}
	for _, choice := range frame.Choices {
		if jsonValuePresent(choice.Message.Content) || len(choice.Message.ToolCalls) > 0 ||
			jsonValuePresent(choice.Message.FunctionCall) || jsonValuePresent(choice.Message.ReasoningContent) ||
			jsonValuePresent(choice.Message.Refusal) {
			return false
		}
	}
	for _, choice := range frame.Choices {
		if choice.FinishReason == "content_filter" {
			return false
		}
	}
	return true
}

func jsonValuePresent(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	return len(raw) > 0 && !bytes.Equal(raw, []byte("null")) && !bytes.Equal(raw, []byte(`""`)) && !bytes.Equal(raw, []byte("[]")) && !bytes.Equal(raw, []byte("{}"))
}

// —— Per-channel stream policy ——

// forceStreamRequestBody rewrites a chat/completions body to ask the upstream
// for a stream (with usage reporting, so the aggregated completion still
// meters). A body that is not a JSON object fails open: the caller drops the
// policy for this attempt and the client's original shape goes through.
func forceStreamRequestBody(body []byte) ([]byte, bool) {
	return rewriteStreamFlag(body, true)
}

// forceNonStreamRequestBody rewrites a chat/completions body to a plain
// non-streaming upstream request.
func forceNonStreamRequestBody(body []byte) ([]byte, bool) {
	return rewriteStreamFlag(body, false)
}

// rewriteStreamFlag edits only `stream` / `stream_options` using raw JSON
// values, so untouched numbers (large integers in tool schemas, seeds, …) keep
// their exact lexemes instead of going through float64 via map[string]any.
func rewriteStreamFlag(body []byte, stream bool) ([]byte, bool) {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(body, &payload); err != nil || payload == nil {
		return body, false
	}
	if stream {
		payload["stream"] = json.RawMessage("true")
		var options map[string]json.RawMessage
		if raw, ok := payload["stream_options"]; ok && !bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			if err := json.Unmarshal(raw, &options); err != nil || options == nil {
				// Non-object stream_options used to be replaced by a fresh
				// object; keep accepting it instead of failing open.
				options = map[string]json.RawMessage{}
			}
		} else {
			options = map[string]json.RawMessage{}
		}
		options["include_usage"] = json.RawMessage("true")
		encodedOptions, err := json.Marshal(options)
		if err != nil {
			return body, false
		}
		payload["stream_options"] = encodedOptions
	} else {
		payload["stream"] = json.RawMessage("false")
		delete(payload, "stream_options")
	}
	out, err := json.Marshal(payload)
	if err != nil {
		return body, false
	}
	return out, true
}

// usageHasAnyCount reports whether a decoded usage object carries at least one
// positive OpenAI-style token count. Zero-only objects are placeholders sent by
// some upstreams and must not clobber real counts in the same stream.
func usageHasAnyCount(usage map[string]any) bool {
	for _, key := range []string{"prompt_tokens", "completion_tokens", "total_tokens", "input_tokens", "output_tokens"} {
		if v, ok := usage[key].(float64); ok && v > 0 {
			return true
		}
	}
	return false
}

// aggregateChoice accumulates one non-stream choice out of its delta series.
type aggregateChoice struct {
	role           string
	content        strings.Builder
	reasoning      strings.Builder
	reasoningAlias strings.Builder
	refusal        strings.Builder
	toolCalls      []map[string]any
	toolSlots      map[int]int
	finishReason   any
}

// aggregateChatStream drains an OpenAI-shaped SSE stream and rebuilds the
// equivalent non-streaming chat.completion JSON: delta fragments merge in
// order (content, reasoning, tool-call arguments by index), the last
// non-null finish_reason and usage frame win. Used by channels whose policy
// forces a streaming upstream for non-streaming clients.
//
// Choices are accumulated per upstream choice index. A stream answering n > 1
// carries one delta series per choice, and folding them into a single message
// used to interleave their text and glue their tool-call arguments together.
func aggregateChatStream(body io.Reader) ([]byte, error) {
	// Bounded like every other replayed body in the relay: a forced upstream
	// stream is buffered whole, so an endless one must not grow unbounded.
	raw, err := readResponseBody(body, preserveBodyReadLimit)
	if err != nil {
		return nil, err
	}
	completion := map[string]any{}
	choices := map[int]*aggregateChoice{}
	var usage map[string]any
	// sawDone/sawFinishReason decide whether the upstream actually finished the
	// generation. An error frame below the finish_reason is an abort, not a
	// keepalive: the buffered text is only part of the answer.
	sawDone := false
	sawFinishReason := false
	abort := streamErrorFrame{}
	sawAbort := false
	for _, frame := range bytes.Split(normalizeSSEFrames(raw), []byte("\n\n")) {
		for _, line := range bytes.Split(frame, []byte("\n")) {
			trimmed := bytes.TrimSpace(line)
			if !bytes.HasPrefix(trimmed, []byte("data:")) {
				continue
			}
			payload := bytes.TrimSpace(trimmed[len("data:"):])
			if len(payload) == 0 {
				continue
			}
			if bytes.Equal(payload, donePayload) {
				sawDone = true
				continue
			}
			var chunk struct {
				ID      string          `json:"id"`
				Created any             `json:"created"`
				Model   string          `json:"model"`
				Error   json.RawMessage `json:"error"`
				Choices []struct {
					Index int `json:"index"`
					Delta struct {
						Role             string `json:"role"`
						Content          string `json:"content"`
						ReasoningContent string `json:"reasoning_content"`
						Reasoning        string `json:"reasoning"`
						Refusal          string `json:"refusal"`
						ToolCalls        []struct {
							Index    int    `json:"index"`
							ID       string `json:"id"`
							Type     string `json:"type"`
							Function struct {
								Name      string `json:"name"`
								Arguments string `json:"arguments"`
							} `json:"function"`
						} `json:"tool_calls"`
					} `json:"delta"`
					FinishReason any `json:"finish_reason"`
				} `json:"choices"`
				Usage map[string]any `json:"usage"`
			}
			if err := json.Unmarshal(payload, &chunk); err != nil {
				continue
			}
			if len(chunk.Error) > 0 && !isJSONNull(chunk.Error) && !sawAbort {
				// Reuse the stream error-frame parser: it reads the object and
				// the plain-string shape and defaults an unknown shape to 502.
				abort = parseStreamErrorFrame(map[string]json.RawMessage{"error": chunk.Error}, chunk.Error)
				sawAbort = true
			}
			if completion["id"] == nil && chunk.ID != "" {
				completion["id"] = chunk.ID
			}
			if completion["created"] == nil && chunk.Created != nil {
				completion["created"] = chunk.Created
			}
			if completion["model"] == nil && chunk.Model != "" {
				completion["model"] = chunk.Model
			}
			if chunk.Usage != nil {
				// Some OpenAI-compatible upstreams emit a zeroed placeholder
				// usage frame (or an extra keepalive frame after the real one);
				// never let it replace real token counts already collected.
				if usage == nil || usageHasAnyCount(chunk.Usage) {
					usage = chunk.Usage
				}
			}
			for _, choice := range chunk.Choices {
				index := choice.Index
				if index < 0 {
					// A negative choice index is upstream misbehaviour; fold the
					// delta into choice 0 instead of dropping its text.
					index = 0
				}
				acc := choices[index]
				if acc == nil {
					acc = &aggregateChoice{toolSlots: map[int]int{}}
					choices[index] = acc
				}
				if choice.Delta.Role != "" {
					acc.role = choice.Delta.Role
				}
				acc.content.WriteString(choice.Delta.Content)
				acc.reasoning.WriteString(choice.Delta.ReasoningContent)
				acc.reasoningAlias.WriteString(choice.Delta.Reasoning)
				acc.refusal.WriteString(choice.Delta.Refusal)
				for _, call := range choice.Delta.ToolCalls {
					slotIdx, ok := acc.toolSlots[call.Index]
					if ok {
						slot := acc.toolCalls[slotIdx]
						curID, _ := slot["id"].(string)
						fn, _ := slot["function"].(map[string]any)
						curName, _ := fn["name"].(string)
						curArgs, _ := fn["arguments"].(string)
						if (call.ID != "" && curID != "" && curID != call.ID) ||
							(call.Function.Name != "" && curName != "" && curName != call.Function.Name && curArgs != "") {
							ok = false
						}
					}
					if !ok {
						// A negative or reused index is not a valid slot:
						// start a fresh slot rather than indexing out of range.
						slotIdx = len(acc.toolCalls)
						acc.toolCalls = append(acc.toolCalls, map[string]any{
							"index": slotIdx, "id": "", "type": "", "function": map[string]any{"name": "", "arguments": ""},
						})
						acc.toolSlots[call.Index] = slotIdx
					}
					slot := acc.toolCalls[slotIdx]
					if call.ID != "" {
						slot["id"] = call.ID
					}
					if call.Type != "" {
						slot["type"] = call.Type
					}
					fn := slot["function"].(map[string]any)
					if call.Function.Name != "" {
						fn["name"] = call.Function.Name
					}
					fn["arguments"] = fn["arguments"].(string) + call.Function.Arguments
				}
				if choice.FinishReason != nil {
					acc.finishReason = choice.FinishReason
					sawFinishReason = true
				}
			}
		}
	}
	// An error frame before any finish_reason aborts the generation mid-answer,
	// and a stream that stops without a finish_reason and without [DONE] was cut
	// short by the upstream. Both leave only part of the answer in the buffer,
	// so the caller has to fail over instead of handing a non-streaming client
	// half a completion dressed up as a success.
	if !sawFinishReason && !sawDone {
		if sawAbort {
			reason := abort.Message
			if reason == "" {
				reason = "upstream aborted the stream"
			}
			return nil, fmt.Errorf("%w: %s", ErrStreamTruncated, reason)
		}
		return nil, fmt.Errorf("%w: %d bytes without a finish_reason or [DONE]", ErrStreamTruncated, len(raw))
	}
	if len(choices) == 0 {
		// Nothing parsed as a choice (e.g. a usage-only stream): keep emitting a
		// single empty choice instead of an empty array.
		choices[0] = &aggregateChoice{toolSlots: map[int]int{}}
	}
	indexes := make([]int, 0, len(choices))
	for index := range choices {
		indexes = append(indexes, index)
	}
	sort.Ints(indexes)
	outChoices := make([]any, 0, len(indexes))
	for _, index := range indexes {
		acc := choices[index]
		message := map[string]any{}
		role := acc.role
		if role == "" {
			role = "assistant"
		}
		message["role"] = role
		message["content"] = acc.content.String()
		if acc.refusal.Len() > 0 {
			message["refusal"] = acc.refusal.String()
		}
		if acc.reasoning.Len() > 0 {
			message["reasoning_content"] = acc.reasoning.String()
		} else if acc.reasoningAlias.Len() > 0 {
			message["reasoning_content"] = acc.reasoningAlias.String()
		}
		if acc.toolCalls != nil {
			message["tool_calls"] = acc.toolCalls
		}
		// An answer with no text — only tool calls, or only a refusal — has no
		// content string: the non-streaming schema says null, and the refusal
		// branch already wrote null. Leaving "" in a tool-call-only aggregation
		// hands typed clients an empty string they treat as "there is text".
		if acc.content.Len() == 0 && (acc.toolCalls != nil || acc.refusal.Len() > 0) {
			message["content"] = nil
		}
		outChoices = append(outChoices, map[string]any{"index": index, "message": message, "finish_reason": acc.finishReason})
	}
	completion["object"] = "chat.completion"
	completion["choices"] = outChoices
	if usage != nil {
		completion["usage"] = usage
	}
	if _, ok := completion["created"]; !ok {
		completion["created"] = time.Now().Unix()
	}
	out, err := json.Marshal(completion)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// normalizeSSEFrames normalizes CRLF to LF so frame splitting is uniform.
func normalizeSSEFrames(raw []byte) []byte {
	if bytes.IndexByte(raw, '\r') < 0 {
		return raw
	}
	return bytes.ReplaceAll(raw, []byte("\r\n"), []byte("\n"))
}

// synthesizeStreamFromCompletion wraps a complete chat.completion JSON into a
// minimal OpenAI chunk stream — one delta carrying the whole message, one
// close frame with the finish reason and usage, then [DONE]. Used by
// channels whose policy forces a non-streaming upstream for streaming
// clients: the client still receives valid SSE, just without token-by-token
// pacing.
func synthesizeStreamFromCompletion(completion []byte) ([]byte, error) {
	var parsed struct {
		ID      string `json:"id"`
		Created any    `json:"created"`
		Model   string `json:"model"`
		Choices []struct {
			Message      map[string]any `json:"message"`
			FinishReason any            `json:"finish_reason"`
		} `json:"choices"`
		Usage map[string]any `json:"usage"`
	}
	if err := json.Unmarshal(completion, &parsed); err != nil {
		return nil, err
	}
	if len(parsed.Choices) == 0 {
		return nil, errors.New("completion has no choices")
	}
	delta := map[string]any{}
	message := parsed.Choices[0].Message
	if role, _ := message["role"].(string); role != "" {
		delta["role"] = role
	}
	if content, ok := message["content"].(string); ok && content != "" {
		delta["content"] = content
	}
	if reasoning, ok := message["reasoning_content"].(string); ok && reasoning != "" {
		delta["reasoning_content"] = reasoning
	}
	if toolCalls, ok := message["tool_calls"]; ok {
		// A non-streaming message lists tool_calls without the streaming-only
		// "index" field. SDKs accumulate streamed calls by index, so stamp a
		// stable index on each entry (without mutating the decoded message).
		if list, ok := toolCalls.([]any); ok {
			indexed := make([]any, 0, len(list))
			for i, item := range list {
				call, ok := item.(map[string]any)
				if !ok {
					indexed = append(indexed, item)
					continue
				}
				withIndex := make(map[string]any, len(call)+1)
				for k, v := range call {
					withIndex[k] = v
				}
				if _, exists := withIndex["index"]; !exists {
					withIndex["index"] = i
				}
				indexed = append(indexed, withIndex)
			}
			delta["tool_calls"] = indexed
		} else {
			delta["tool_calls"] = toolCalls
		}
	}
	finishReason := any("stop")
	if reason, ok := parsed.Choices[0].FinishReason.(string); ok && reason != "" {
		finishReason = reason
	}
	base := map[string]any{
		"id": parsed.ID, "object": "chat.completion.chunk",
		"created": parsed.Created, "model": parsed.Model,
		"choices": []any{map[string]any{"index": 0, "delta": delta, "finish_reason": nil}},
	}
	final := map[string]any{
		"id": parsed.ID, "object": "chat.completion.chunk",
		"created": parsed.Created, "model": parsed.Model,
		"choices": []any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": finishReason}},
	}
	if parsed.Usage != nil {
		final["usage"] = parsed.Usage
	}
	stream := bytes.Buffer{}
	for _, chunk := range []map[string]any{base, final} {
		encoded, err := json.Marshal(chunk)
		if err != nil {
			return nil, err
		}
		stream.Write([]byte("data: "))
		stream.Write(encoded)
		stream.Write([]byte("\n\n"))
	}
	stream.Write([]byte("data: [DONE]\n\n"))
	return stream.Bytes(), nil
}
