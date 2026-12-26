package proxy

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"time"
)

// duplicateReasoningCooldown is how long a route member is cooled after it
// answers with its reasoning copied into content and no tool calls. The client
// (aionrs) retries a purely-reasoning stream automatically after ~1s, so this
// window only has to keep that retry off the faulty member; five minutes also
// spares the user a manual retry landing on the same flaky upstream.
const duplicateReasoningCooldown = 5 * time.Minute

// duplicateReasoningGuard is an SSE stream wrapper for chat/completions that
// catches the "reasoning copied into content" upstream failure.
//
// Some reasoner upstreams occasionally emit a turn whose delta.content is a
// verbatim copy of delta.reasoning_content, with finish_reason "stop" and no
// tool_calls. The agent client treats that as a normal final answer: the turn
// ends, the planned tool call is lost, and the user sees the thinking text
// duplicated in the reply body.
//
// The guard streams reasoning deltas immediately (thinking stays live) but
// withholds content frames while the accumulated content still matches the
// reasoning prefix. If the content diverges, or tool_calls show up, the held
// frames are flushed in order and the stream passes through untouched. If the
// stream finishes with content == reasoning and no tool calls, the held
// content, the finish frame and [DONE] are all dropped: the client sees an SSE
// stream that ends without a terminal event. aionrs classifies that as a
// retryable connection error whose outcome is FailedEmpty (thinking deltas do
// not count as answer content) and re-sends the request, which the gateway
// routes away from the cooled member. No fake text ever reaches the client.
type duplicateReasoningGuard struct {
	src       io.ReadCloser
	onAnomaly func()

	raw     []byte
	out     []byte
	eof     bool
	readErr error
	done    bool

	reasoning strings.Builder
	content   strings.Builder
	held      [][]byte
	heldBytes int

	hasToolCalls bool
	disabled     bool // pass every frame through: no longer a candidate for the copy check
	decided      bool // a finish frame was evaluated (or the stream is finished)
	anomaly      bool
}

func newDuplicateReasoningGuard(src io.ReadCloser, onAnomaly func()) io.ReadCloser {
	return &duplicateReasoningGuard{src: src, onAnomaly: onAnomaly}
}

func (g *duplicateReasoningGuard) Close() error {
	return g.src.Close()
}

func (g *duplicateReasoningGuard) Read(p []byte) (int, error) {
	for len(g.out) == 0 {
		if g.done {
			if g.readErr != nil {
				err := g.readErr
				g.readErr = nil
				return 0, err
			}
			return 0, io.EOF
		}
		if g.eof {
			if g.readErr != nil {
				// The upstream failed mid-stream. Every byte already received must
				// still reach the client before the error: content frames the guard
				// is holding (up to duplicateReasoningHoldLimit) are part of the
				// answer the upstream did deliver, and a trailing partial event is
				// likewise upstream output. Dropping them would truncate the answer
				// further than the upstream actually failed, and the client would
				// have no way to tell the two apart.
				g.flushHeld()
				if len(g.raw) > 0 {
					g.emit(g.raw)
					g.raw = nil
				}
				g.done = true
				if len(g.out) > 0 {
					// Hand these bytes out first; the next Read reports readErr.
					break
				}
				err := g.readErr
				g.readErr = nil
				return 0, err
			}
			g.finish()
			continue
		}
		buf := make([]byte, 32*1024)
		k, err := g.src.Read(buf)
		if k > 0 {
			g.raw = append(g.raw, buf[:k]...)
			g.drain(false)
		}
		if err != nil {
			if err == io.EOF {
				g.eof = true
				g.drain(true)
			} else {
				g.eof = true
				g.readErr = err
			}
		}
	}
	k := copy(p, g.out)
	g.out = g.out[k:]
	return k, nil
}

// finish runs the end-of-stream decision when the upstream closed without
// sending [DONE] (or without a finish frame).
func (g *duplicateReasoningGuard) finish() {
	if !g.decided {
		if g.duplicateReasoning(pendingFinishReason) {
			g.triggerAnomaly()
			return
		}
		g.flushHeld()
	}
	g.done = true
}

// duplicateReasoningHoldLimit bounds the two buffers the guard keeps: the held
// content frames and the not-yet-terminated event prefix. Both grow with the
// upstream body, and neither has a natural ceiling — a channel that streams a
// very long "content copies the reasoning" answer, or one that never emits an
// event boundary, would otherwise make every in-flight stream buffer its whole
// answer in memory. Past the cap the guard stops intercepting and passes the
// bytes through untouched, which is always safe: it can only fail to *catch* a
// duplicated answer, never corrupt one.
const duplicateReasoningHoldLimit = 256 << 10

// pendingFinishReason stands for a missing finish_reason at end of stream.
const pendingFinishReason = ""

// eventHasData reports whether an event carries a data line, i.e. whether it can
// change what the client sees. Pure comment/heartbeat events ("… : ping") cannot,
// so the guard keeps working through them instead of giving up.
func eventHasData(event []byte) bool {
	for _, line := range bytes.Split(event, []byte("\n")) {
		if bytes.HasPrefix(bytes.TrimLeft(line, " \t"), []byte("data:")) {
			return true
		}
	}
	return false
}

func (g *duplicateReasoningGuard) drain(final bool) {
	for {
		idx, sepLen := sseEventBoundary(g.raw)
		if idx < 0 {
			break
		}
		event := g.raw[:idx]
		sep := g.raw[idx : idx+sepLen]
		g.processEvent(event, sep)
		g.raw = g.raw[idx+sepLen:]
		if g.done {
			g.raw = nil
			return
		}
	}
	if final && len(g.raw) > 0 {
		g.processEvent(g.raw, nil)
		g.raw = nil
		return
	}
	if !g.disabled && len(g.raw) > duplicateReasoningHoldLimit {
		// An upstream that never terminates its events would otherwise buffer
		// without limit; give up the interception and pass the bytes through.
		g.disabled = true
		g.flushHeld()
		g.emit(g.raw)
		g.raw = nil
	}
}

func (g *duplicateReasoningGuard) emit(raw []byte) {
	g.out = append(g.out, raw...)
}

func (g *duplicateReasoningGuard) flushHeld() {
	for _, raw := range g.held {
		g.emit(raw)
	}
	g.held = nil
	g.heldBytes = 0
}

func (g *duplicateReasoningGuard) processEvent(event, sep []byte) {
	rawEvent := make([]byte, 0, len(event)+len(sep))
	rawEvent = append(rawEvent, event...)
	rawEvent = append(rawEvent, sep...)

	if g.decided {
		g.emit(rawEvent)
		return
	}
	payload, ok := singleDataPayload(event)
	if !ok {
		if len(g.held) > 0 && eventHasData(event) {
			// An event the guard cannot interpret, arriving while it still holds
			// frames: stop intercepting and release what it has. Emitting this
			// event first would put it ahead of held answer text, and the bytes
			// would no longer match the upstream order byte for byte.
			g.disabled = true
			g.flushHeld()
		}
		g.emit(rawEvent)
		return
	}
	if bytes.Equal(bytes.TrimSpace(payload), donePayload) {
		if g.duplicateReasoning(pendingFinishReason) {
			g.triggerAnomaly()
			return
		}
		g.flushHeld()
		g.emit(rawEvent)
		g.decided = true
		return
	}

	var chunk dupReasoningChunk
	if err := json.Unmarshal(payload, &chunk); err != nil {
		// A single data line the guard cannot model (a JSON scalar, an object
		// with an unexpected shape, truncated JSON). Same rule as an
		// uninterpretable event: release what is held first so this event
		// cannot jump ahead of the answer text, then stop intercepting.
		if len(g.held) > 0 {
			g.disabled = true
			g.flushHeld()
		}
		g.emit(rawEvent)
		return
	}
	if len(chunk.Choices) != 1 {
		// Usage-only chunks (choices: []) carry no content; multi-choice
		// streams are outside the guard's contract, so stop intercepting.
		if len(chunk.Choices) == 0 {
			if len(g.held) > 0 {
				// Keep stream order. While content frames are still held, a
				// usage-only chunk must queue behind them instead of jumping
				// ahead: plenty of clients treat a choices:[] usage chunk as the
				// end of the turn, and everything the guard released afterwards
				// (the actual answer) would then be dropped on the floor.
				if g.heldBytes+len(rawEvent) <= duplicateReasoningHoldLimit {
					g.held = append(g.held, rawEvent)
					g.heldBytes += len(rawEvent)
					return
				}
				g.disabled = true
				g.flushHeld()
			}
			g.emit(rawEvent)
			return
		}
		g.disabled = true
		g.flushHeld()
		g.emit(rawEvent)
		return
	}
	choice := chunk.Choices[0]
	finishReason := ""
	if choice.FinishReason != nil {
		finishReason = *choice.FinishReason
	}

	delta := choice.Delta
	contentPiece := jsonRawString(delta.Content)
	reasoningPiece := delta.ReasoningContent
	if reasoningPiece == "" {
		reasoningPiece = delta.Reasoning
	}
	toolPresent := jsonRawPresent(delta.ToolCalls) || jsonRawPresent(delta.FunctionCall)

	if reasoningPiece != "" {
		g.reasoning.WriteString(reasoningPiece)
	}
	if toolPresent {
		g.hasToolCalls = true
		// A turn that carries tool calls is a successful agent step even if
		// its content copies the reasoning: release any held content ahead of
		// the tool frame and stop intercepting this stream.
		g.disabled = true
	}
	if contentPiece != "" && !g.disabled {
		g.content.WriteString(contentPiece)
		if g.hasToolCalls || strings.TrimSpace(g.reasoning.String()) == "" || !duplicatePrefixCompatible(g.content.String(), g.reasoning.String()) {
			g.disabled = true
		}
	}

	if finishReason != "" {
		g.decided = true
		if g.duplicateReasoning(finishReason) {
			g.triggerAnomaly()
			return
		}
		g.flushHeld()
		g.emit(rawEvent)
		return
	}

	if g.disabled {
		g.flushHeld()
		g.emit(rawEvent)
		return
	}

	if contentPiece != "" {
		// Still compatible with (a prefix of) the reasoning: hold this frame
		// until the stream proves whether it is a verbatim copy or a real
		// answer.
		if g.heldBytes+len(rawEvent) > duplicateReasoningHoldLimit {
			// Too much held text to keep playing detective: release what we
			// have and let the rest of the stream through untouched.
			g.disabled = true
			g.flushHeld()
			g.emit(rawEvent)
			return
		}
		g.held = append(g.held, rawEvent)
		g.heldBytes += len(rawEvent)
		return
	}

	// Reasoning-only (or metadata) frame. If a held content prefix no longer
	// matches the grown reasoning, release the held text before this frame so
	// order is preserved.
	if len(g.held) > 0 && reasoningPiece != "" && !duplicatePrefixCompatible(g.content.String(), g.reasoning.String()) {
		g.disabled = true
		g.flushHeld()
	}
	g.emit(rawEvent)
}

func (g *duplicateReasoningGuard) duplicateReasoning(finishReason string) bool {
	if g.disabled || g.hasToolCalls {
		return false
	}
	if finishReason != "" && finishReason != "stop" {
		return false
	}
	c := strings.TrimSpace(g.content.String())
	r := strings.TrimSpace(g.reasoning.String())
	return c != "" && r != "" && c == r
}

func (g *duplicateReasoningGuard) triggerAnomaly() {
	if g.anomaly {
		return
	}
	g.anomaly = true
	g.decided = true
	g.done = true
	g.held = nil
	// An SSE comment carries the diagnosis for humans/logs without giving
	// clients a terminal event: aionrs turns the missing terminator into a
	// retryable Connection error and re-sends the request.
	g.out = append(g.out, []byte(": meta-gateway: duplicate reasoning content without tool calls; stream truncated for retry\n\n")...)
	if g.onAnomaly != nil {
		g.onAnomaly()
	}
}

type dupReasoningChunk struct {
	Choices []dupReasoningChoice `json:"choices"`
}

type dupReasoningChoice struct {
	FinishReason *string           `json:"finish_reason"`
	Delta        dupReasoningDelta `json:"delta"`
}

type dupReasoningDelta struct {
	Content          json.RawMessage `json:"content"`
	ReasoningContent string          `json:"reasoning_content"`
	Reasoning        string          `json:"reasoning"`
	ToolCalls        json.RawMessage `json:"tool_calls"`
	FunctionCall     json.RawMessage `json:"function_call"`
}

// duplicatePrefixCompatible reports whether content could still end up equal
// to reasoning: after trimming surrounding whitespace, one must be a prefix of
// the other.
func duplicatePrefixCompatible(content, reasoning string) bool {
	c := strings.TrimSpace(content)
	r := strings.TrimSpace(reasoning)
	if c == "" {
		return true
	}
	return strings.HasPrefix(c, r) || strings.HasPrefix(r, c)
}

func jsonRawString(raw json.RawMessage) string {
	s := bytes.TrimSpace(raw)
	if len(s) == 0 || s[0] != '"' {
		return ""
	}
	var out string
	if json.Unmarshal(s, &out) != nil {
		return ""
	}
	return out
}

func jsonRawPresent(raw json.RawMessage) bool {
	s := bytes.TrimSpace(raw)
	if len(s) == 0 {
		return false
	}
	switch string(s) {
	case "null", "[]", "{}", `""`:
		return false
	}
	return true
}

// isDuplicateReasoningCompletion inspects a non-streaming chat/completions
// JSON body for the same failure the streaming guard catches. It returns true
// only when the single choice has no tool calls, finishes normally (or has no
// finish_reason) and its trimmed content is non-empty and identical to the
// trimmed reasoning it carries.
func isDuplicateReasoningCompletion(raw []byte) bool {
	var body struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				Content          json.RawMessage `json:"content"`
				ReasoningContent string          `json:"reasoning_content"`
				Reasoning        string          `json:"reasoning"`
				ToolCalls        json.RawMessage `json:"tool_calls"`
				FunctionCall     json.RawMessage `json:"function_call"`
			} `json:"message"`
		} `json:"choices"`
	}
	if json.Unmarshal(raw, &body) != nil || len(body.Choices) != 1 {
		return false
	}
	choice := body.Choices[0]
	if choice.FinishReason != "" && choice.FinishReason != "stop" {
		return false
	}
	if jsonRawPresent(choice.Message.ToolCalls) || jsonRawPresent(choice.Message.FunctionCall) {
		return false
	}
	content := strings.TrimSpace(jsonRawString(choice.Message.Content))
	reasoning := choice.Message.ReasoningContent
	if reasoning == "" {
		reasoning = choice.Message.Reasoning
	}
	reasoning = strings.TrimSpace(reasoning)
	return content != "" && reasoning != "" && content == reasoning
}
