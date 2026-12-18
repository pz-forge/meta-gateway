package dsml

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
)

// NewStreamGuard wraps an OpenAI chat.completion.chunk SSE stream and repairs a
// malformed DSML tool call as it flows past.
//
// It is intentionally transparent: a stream that carries no DSML marker passes
// through byte-for-byte (every frame is forwarded verbatim; no terminator is
// fabricated). The only per-frame cost on a clean stream is that a content /
// reasoning delta whose text ends in a character that could begin a DSML tag
// ("<", "</", or a leading "｜") is held for one frame so a marker split across
// two frames is still caught.
//
// When a marker does appear the affected text is no longer emitted; it is
// buffered and, at end of stream, turned into a standard streaming tool_calls
// delta followed by a finish_reason=stop/tool_calls frame so the agent executes
// the recovered call instead of stalling on a wall of tags.
func NewStreamGuard(src io.ReadCloser) io.ReadCloser {
	return &streamGuard{src: src}
}

type streamGuard struct {
	src io.ReadCloser

	raw  []byte
	out  bytes.Buffer
	eof  bool
	done bool

	template map[string]any

	contentCarry       string
	reasoningCarry     string
	dsmlContent        strings.Builder
	dsmlReasoning      strings.Builder
	contentTriggered   bool
	reasoningTriggered bool
	nativeToolCalls    bool
	finishEmitted      bool
}

func (g *streamGuard) Close() error { return g.src.Close() }

func (g *streamGuard) triggered() bool { return g.contentTriggered || g.reasoningTriggered }

func (g *streamGuard) Read(p []byte) (int, error) {
	for {
		if g.out.Len() > 0 {
			return g.out.Read(p)
		}
		if g.eof {
			if !g.done {
				g.finalize()
			}
			if g.out.Len() > 0 {
				return g.out.Read(p)
			}
			return 0, io.EOF
		}
		buf := make([]byte, 16*1024)
		n, err := g.src.Read(buf)
		if n > 0 {
			g.raw = append(g.raw, buf[:n]...)
			g.drainEvents()
		}
		if err != nil {
			g.eof = true
		}
	}
}

func (g *streamGuard) drainEvents() {
	for {
		idx, sepLen := indexEventEnd(g.raw)
		if idx < 0 {
			return
		}
		event := g.raw[:idx]
		g.raw = g.raw[idx+sepLen:]
		g.processEvent(event)
	}
}

func indexEventEnd(b []byte) (int, int) {
	lf := bytes.Index(b, []byte("\n\n"))
	crlf := bytes.Index(b, []byte("\r\n\r\n"))
	switch {
	case lf >= 0 && (crlf < 0 || lf <= crlf):
		return lf, 2
	case crlf >= 0:
		return crlf, 4
	default:
		return -1, 0
	}
}

func (g *streamGuard) processEvent(event []byte) {
	trimmed := bytes.TrimSpace(event)
	if len(trimmed) == 0 {
		return
	}
	if !bytes.HasPrefix(trimmed, []byte("data:")) {
		g.out.Write(event)
		g.out.WriteString("\n\n")
		return
	}
	payload := bytes.TrimSpace(trimmed[len("data:"):])
	if bytes.Equal(payload, []byte("[DONE]")) {
		if g.triggered() {
			g.emitRecoveredOrStop()
		} else {
			g.flushCarries()
		}
		g.out.WriteString("data: [DONE]\n\n")
		g.done = true
		return
	}
	g.processChunk(payload)
}

func (g *streamGuard) processChunk(payload []byte) {
	dec := json.NewDecoder(bytes.NewReader(payload))
	dec.UseNumber()
	var chunk map[string]any
	if err := dec.Decode(&chunk); err != nil {
		g.emitRaw(payload)
		return
	}
	if g.template == nil {
		g.template = map[string]any{}
		for _, k := range []string{"id", "object", "created", "model", "system_fingerprint"} {
			if v, ok := chunk[k]; ok {
				g.template[k] = v
			}
		}
	}
	choices, _ := chunk["choices"].([]any)
	if len(choices) == 0 {
		g.emitRaw(payload)
		return
	}
	choice, _ := choices[0].(map[string]any)
	delta, _ := choice["delta"].(map[string]any)
	if delta == nil {
		delta = map[string]any{}
	}
	if tc, ok := delta["tool_calls"].([]any); ok && len(tc) > 0 {
		g.nativeToolCalls = true
	}
	finishReason, _ := choice["finish_reason"].(string)
	content, _ := delta["content"].(string)
	reasoning, _ := delta["reasoning_content"].(string)
	hasText := content != "" || reasoning != ""

	if g.nativeToolCalls {
		g.emitRaw(payload)
		return
	}

	if hasText {
		// Per-field handling: each of content / reasoning keeps its own hold-back
		// and trigger state, so reasoning arriving first (as real upstreams emit)
		// never swallows the content-channel prose.
		g.emitTextFrame(payload, content, reasoning)
	}

	if finishReason != "" {
		if g.triggered() {
			g.emitRecoveredOrStop()
			return
		}
		g.flushCarries()
		if !hasText {
			g.emitRaw(payload)
		}
		return
	}

	if !hasText {
		g.emitRaw(payload)
	}
}

// emitTextFrame forwards one content/reasoning delta. If nothing needs holding
// back it emits the original frame verbatim; otherwise it re-encodes the frame
// with the safe prefix and (if a tag just completed) diverts the tail to a sink.
func (g *streamGuard) emitTextFrame(payload []byte, content, reasoning string) {
	preCarryC, preCarryR := g.contentCarry, g.reasoningCarry
	var emitC, emitR string
	if content != "" {
		emitC, _ = g.consumeField(content, &g.dsmlContent, &g.contentCarry, &g.contentTriggered)
	}
	if reasoning != "" {
		emitR, _ = g.consumeField(reasoning, &g.dsmlReasoning, &g.reasoningCarry, &g.reasoningTriggered)
	}
	// Byte-for-byte passthrough: nothing held before, nothing held after, and the
	// emittable text equals the original.
	if preCarryC == "" && preCarryR == "" && g.contentCarry == "" && g.reasoningCarry == "" &&
		emitC == content && emitR == reasoning {
		g.emitRaw(payload)
		return
	}
	if emitC != "" {
		g.emitDelta("content", emitC)
	}
	if emitR != "" {
		g.emitDelta("reasoning_content", emitR)
	}
}

// consumeField applies hold-back + marker detection to one field's delta value.
// It returns the text safe to emit now; any DSML tail is written to sink.
func (g *streamGuard) consumeField(add string, sink *strings.Builder, carry *string, triggered *bool) (string, bool) {
	if *triggered {
		sink.WriteString(add)
		return "", true
	}
	combined := *carry + add
	if idx := firstMarkerStart(combined); idx >= 0 {
		sink.WriteString(combined[idx:])
		*triggered = true
		*carry = ""
		return combined[:idx], true
	}
	emit, newCarry := splitSafe(combined)
	*carry = newCarry
	return emit, false
}

// splitSafe splits combined into an emittable prefix and a small trailing carry
// that could be the beginning of a DSML tag ("<", "</", or a prefix of the
// marker token).
func splitSafe(combined string) (emit, carry string) {
	r := []rune(combined)
	m := []rune(marker)
	maxK := len(m) - 1
	if maxK > len(r) {
		maxK = len(r)
	}
	for k := maxK; k >= 1; k-- {
		if string(r[len(r)-k:]) == string(m[:k]) {
			cut := len(r) - k
			// Hold back any "<" / "</" directly in front of the partial marker
			// too, so startsTag still sees the tag delimiter when the marker
			// completes in the next chunk.
			for cut > 0 && (r[cut-1] == '<' || r[cut-1] == '/') {
				cut--
			}
			return string(r[:cut]), string(r[cut:])
		}
	}
	if strings.HasSuffix(combined, "</") {
		return combined[:len(combined)-2], "</"
	}
	if strings.HasSuffix(combined, "<") {
		return combined[:len(combined)-1], "<"
	}
	return combined, ""
}

func (g *streamGuard) emitDelta(field, text string) {
	chunk := g.cloneShell()
	chunk["choices"] = []any{map[string]any{
		"index":         0,
		"delta":         map[string]any{field: text},
		"finish_reason": nil,
	}}
	g.writeChunk(chunk)
}

func (g *streamGuard) emitRaw(payload []byte) {
	g.out.WriteString("data: ")
	g.out.Write(payload)
	g.out.WriteString("\n\n")
}

func (g *streamGuard) cloneShell() map[string]any {
	shell := map[string]any{"object": "chat.completion.chunk"}
	for k, v := range g.template {
		shell[k] = v
	}
	return shell
}

func (g *streamGuard) writeChunk(chunk map[string]any) {
	b, err := json.Marshal(chunk)
	if err != nil {
		return
	}
	g.emitRaw(b)
}

func (g *streamGuard) flushCarries() {
	if g.contentCarry != "" {
		g.emitDelta("content", g.contentCarry)
		g.contentCarry = ""
	}
	if g.reasoningCarry != "" {
		g.emitDelta("reasoning_content", g.reasoningCarry)
		g.reasoningCarry = ""
	}
}

// emitRecoveredOrStop emits recovered tool_calls (or, when nothing parses, a
// plain stop finish) exactly once. Idempotent.
func (g *streamGuard) emitRecoveredOrStop() {
	if g.finishEmitted {
		return
	}
	g.flushCarries()
	source := g.dsmlContent.String()
	if source == "" {
		source = g.dsmlReasoning.String()
	}
	calls := parseInvokes(source)
	if len(calls) == 0 {
		end := g.cloneShell()
		end["choices"] = []any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"}}
		g.writeChunk(end)
		g.finishEmitted = true
		return
	}
	tcs := make([]any, len(calls))
	for i, call := range calls {
		args, err := json.Marshal(call.params)
		if err != nil {
			args = []byte("{}")
		}
		tcs[i] = map[string]any{
			"index": i,
			"id":    "call_dsml_" + itoa(i),
			"type":  "function",
			"function": map[string]any{
				"name":      call.name,
				"arguments": string(args),
			},
		}
	}
	open := g.cloneShell()
	open["choices"] = []any{map[string]any{"index": 0, "delta": map[string]any{"tool_calls": tcs}, "finish_reason": nil}}
	g.writeChunk(open)
	end := g.cloneShell()
	end["choices"] = []any{map[string]any{"index": 0, "delta": map[string]any{}, "finish_reason": "tool_calls"}}
	g.writeChunk(end)
	g.finishEmitted = true
}

func (g *streamGuard) finalize() {
	if len(bytes.TrimSpace(g.raw)) > 0 {
		rest := g.raw
		g.raw = nil
		g.processEvent(rest)
	}
	if !g.done {
		if g.triggered() {
			g.emitRecoveredOrStop()
			g.out.WriteString("data: [DONE]\n\n")
		} else {
			g.flushCarries()
		}
		g.done = true
	}
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var b [20]byte
	p := len(b)
	for i > 0 {
		p--
		b[p] = byte('0' + i%10)
		i /= 10
	}
	return string(b[p:])
}
