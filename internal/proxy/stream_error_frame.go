package proxy

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"strings"
)

// normalizeStreamErrorFrames wraps an SSE stream and gives in-stream error
// frames the numeric HTTP status strict clients look for.
//
// Upstreams occasionally end a 200 SSE stream with a JSON error frame such as
// `data: {"error":{"message":"Upstream request failed","type":"server_error"}}`.
// Clients that classify errors by numeric status (aionrs reads error.code,
// error.status, body.code, body.status and accepts 400-599) cannot place such a
// frame: it falls back to an "unknown upstream error" that is never retried.
// Stamping "status": 502 on such frames lets them classify it as an upstream
// gateway error instead. Frames that already carry a numeric status, and every
// other event (including "error": null and non-JSON payloads), pass through
// byte-for-byte.
func normalizeStreamErrorFrames(src io.ReadCloser) io.ReadCloser {
	return &streamErrorNormalizer{src: src}
}

type streamErrorNormalizer struct {
	src     io.ReadCloser
	raw     []byte // bytes read from src that are not yet a complete SSE event
	out     []byte // processed bytes ready for the caller
	buf     []byte // reusable read buffer; allocated once per stream, not per Read
	eof     bool
	readErr error
	// passthrough is set once n.raw exceeds maxBufferedEventBytes without an
	// event boundary: the rest of the stream is copied verbatim instead of
	// being buffered and normalized.
	passthrough bool
}

// maxBufferedEventBytes bounds how much of a single unterminated SSE event the
// normalizer will hold in memory while waiting for the blank-line separator.
// Error frames it rewrites are a few hundred bytes, so a payload near this size
// is not something it can normalize anyway. Without the bound an upstream that
// never emits the separator (data lines separated by single newlines, or a
// non-SSE body returned for a stream request) would grow n.raw for the whole
// response - on every streaming request the gateway relays.
const maxBufferedEventBytes = 1 << 20

func (n *streamErrorNormalizer) Close() error {
	return n.src.Close()
}

func (n *streamErrorNormalizer) Read(p []byte) (int, error) {
	for len(n.out) == 0 {
		if n.eof {
			if n.readErr != nil {
				err := n.readErr
				n.readErr = nil
				return 0, err
			}
			return 0, io.EOF
		}
		if n.buf == nil {
			n.buf = make([]byte, 32*1024)
		}
		k, err := n.src.Read(n.buf)
		if k > 0 {
			n.raw = append(n.raw, n.buf[:k]...)
			n.drain(false)
		}
		if err != nil {
			if err == io.EOF {
				n.eof = true
				n.drain(true)
			} else {
				n.eof = true
				n.readErr = err
			}
		}
	}
	k := copy(p, n.out)
	n.out = n.out[k:]
	return k, nil
}

// drain moves every complete SSE event out of n.raw. With final set, any bytes
// left over are processed as the last event: streams sometimes end without the
// trailing blank line.
func (n *streamErrorNormalizer) drain(final bool) {
	if n.passthrough {
		n.out = append(n.out, n.raw...)
		n.raw = n.raw[:0]
		return
	}
	for {
		idx, sepLen := sseEventBoundary(n.raw)
		if idx < 0 {
			break
		}
		// processEvent returns nil when the event is passed through unchanged;
		// then the raw bytes go straight to n.out without an extra copy.
		if out := n.processEvent(n.raw[:idx], n.raw[idx:idx+sepLen]); out != nil {
			n.out = append(n.out, out...)
		} else {
			n.out = append(n.out, n.raw[:idx+sepLen]...)
		}
		n.raw = n.raw[idx+sepLen:]
	}
	if final && len(n.raw) > 0 {
		if out := n.processEvent(n.raw, nil); out != nil {
			n.out = append(n.out, out...)
		} else {
			n.out = append(n.out, n.raw...)
		}
		n.raw = nil
		return
	}
	if len(n.raw) >= maxBufferedEventBytes {
		// The stream has gone past the cap without an event separator: an
		// upstream that uses single-newline "SSE" or answers a stream request
		// with a plain body. Stop buffering, flush what we have and pass every
		// remaining byte through verbatim.
		n.passthrough = true
		n.out = append(n.out, n.raw...)
		n.raw = n.raw[:0]
	}
}

// sseEventBoundary returns the index and length of the first SSE event
// separator ("\n\n" or "\r\n\r\n") in b, or -1 when b holds no complete event.
func sseEventBoundary(b []byte) (int, int) {
	i := bytes.Index(b, []byte("\n\n"))
	j := bytes.Index(b, []byte("\r\n\r\n"))
	switch {
	case i < 0 && j < 0:
		return -1, 0
	case i < 0:
		return j, 4
	case j < 0 || i < j:
		return i, 2
	default:
		return j, 4
	}
}

// processEvent returns the rewritten event bytes when the event carries a
// stream error frame that needs a status attached, and nil when it should pass
// through unchanged (the caller then writes the raw bytes, avoiding a copy).
func (n *streamErrorNormalizer) processEvent(event, sep []byte) []byte {
	payload, ok := singleDataPayload(event)
	if !ok || bytes.Equal(payload, donePayload) {
		return nil
	}
	normalized, changed := normalizeStreamErrorPayload(payload)
	if !changed {
		return nil
	}
	out := make([]byte, 0, len(normalized)+len(sep)+8)
	out = append(out, "data: "...)
	out = append(out, normalized...)
	out = append(out, sep...)
	return out
}

var donePayload = []byte("[DONE]")

// singleDataPayload extracts the payload of an SSE event that consists of
// exactly one data line (plus blank lines). Any other shape - comments, event:
// lines, multiple data lines - is reported as not handled so it stays untouched.
// The returned slice aliases event; no copy is made.
func singleDataPayload(event []byte) ([]byte, bool) {
	var payload []byte
	dataLines := 0
	for _, line := range bytes.Split(event, []byte("\n")) {
		line = bytes.TrimSuffix(line, []byte("\r"))
		if len(line) == 0 {
			continue
		}
		if !bytes.HasPrefix(line, []byte("data:")) {
			return nil, false
		}
		dataLines++
		if dataLines > 1 {
			return nil, false
		}
		payload = bytes.TrimPrefix(line[len("data:"):], []byte(" "))
	}
	return payload, dataLines == 1
}

// normalizeStreamErrorPayload inspects one SSE data payload. It only rewrites a
// JSON object whose "error" field is non-null and carries no numeric HTTP
// status of its own; everything else is returned unchanged.
func normalizeStreamErrorPayload(payload []byte) ([]byte, bool) {
	// Fast path: the rewrite below only ever fires for a payload that carries an
	// "error" key. A normal stream chunk (delta/content, usage-only, [DONE]) has
	// none, so skip the JSON decode - it allocated a map plus per-field slices on
	// every single chunk of every streaming response. A false positive here (the
	// word "error" inside message content) just falls through to the full parse.
	if !bytes.Contains(payload, []byte(`"error"`)) {
		return nil, false
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(payload, &body); err != nil {
		return nil, false
	}
	errRaw, ok := body["error"]
	if !ok || isJSONNull(errRaw) {
		return nil, false
	}
	if hasNumericHTTPStatus(body) {
		return nil, false
	}
	trimmed := bytes.TrimSpace(errRaw)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var errObj map[string]json.RawMessage
		if err := json.Unmarshal(trimmed, &errObj); err != nil {
			return nil, false
		}
		if hasNumericHTTPStatus(errObj) {
			return nil, false
		}
		errObj["status"] = json.RawMessage(strconv.Itoa(streamErrorStatus(errObj)))
		merged, err := json.Marshal(errObj)
		if err != nil {
			return nil, false
		}
		body["error"] = merged
	} else {
		// `{"error":"some message"}` has nowhere to put the status inside the
		// error; a top-level numeric status is what strict clients look at next.
		body["status"] = json.RawMessage(strconv.Itoa(streamErrorStatus(body)))
	}
	out, err := json.Marshal(body)
	if err != nil {
		return nil, false
	}
	return out, true
}

func isJSONNull(raw json.RawMessage) bool {
	return bytes.Equal(bytes.TrimSpace(raw), []byte("null"))
}

// hasNumericHTTPStatus reports whether any of the JSON object's code/status
// fields is a numeric 400-599 code (number or numeric string), mirroring how
// aionrs classifies in-stream error frames.
func hasNumericHTTPStatus(fields map[string]json.RawMessage) bool {
	for _, key := range []string{"code", "status"} {
		raw, ok := fields[key]
		if ok && isHTTPStatusCode(raw) {
			return true
		}
	}
	return false
}

func isHTTPStatusCode(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return false
	}
	var code int
	if raw[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return false
		}
		v, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			return false
		}
		code = v
	} else if json.Unmarshal(raw, &code) != nil {
		return false
	}
	return code >= 400 && code <= 599
}

// streamErrorStatus picks the numeric status stamped onto an upstream error
// frame. 502 is the default because the upstream gateway failed mid-stream;
// unmistakable hints get a closer code since clients treat 429/504 specially.
func streamErrorStatus(fields map[string]json.RawMessage) int {
	text := strings.ToLower(jsonFieldStrings(fields, "type", "code", "message"))
	switch {
	case strings.Contains(text, "rate limit"), strings.Contains(text, "rate_limit"), strings.Contains(text, "too many requests"):
		return 429
	case strings.Contains(text, "timeout"), strings.Contains(text, "timed out"), strings.Contains(text, "deadline exceeded"):
		return 504
	default:
		return 502
	}
}

func jsonFieldStrings(fields map[string]json.RawMessage, keys ...string) string {
	var b strings.Builder
	for _, key := range keys {
		raw, ok := fields[key]
		if !ok {
			continue
		}
		var s string
		if json.Unmarshal(raw, &s) == nil {
			b.WriteString(s)
			b.WriteByte(' ')
		}
	}
	return b.String()
}

// streamErrorFrame is the parsed shape of an upstream error frame that opened
// a 200 SSE stream before any content.
type streamErrorFrame struct {
	Status  int
	Message string
}

// firstFrameStreamError inspects the buffered prefix of a 200 SSE stream and
// reports the error when the stream opened with an error frame and has not
// produced any content yet. The client has received nothing at this point, so
// the candidate can fail over like a plain upstream error instead of
// committing the error frame to the client.
//
// Fail-open: content frames, non-JSON payloads, events without "choices" and
// without "error" (other stream dialects), and mixed content+error frames
// return ok=false and the stream is handled exactly as before.
func firstFrameStreamError(prefix []byte) (streamErrorFrame, bool) {
	normalized := bytes.ReplaceAll(prefix, []byte("\r\n"), []byte("\n"))
	frames := bytes.Split(normalized, []byte("\n\n"))
	if len(frames) > 0 {
		// The trailing element is either empty or a partial frame; neither can
		// be trusted as a complete event.
		frames = frames[:len(frames)-1]
	}
	found := false
	var frameErr streamErrorFrame
	for _, frame := range frames {
		payload, ok := singleDataPayload(frame)
		if !ok || len(bytes.TrimSpace(payload)) == 0 || bytes.Equal(payload, donePayload) {
			continue
		}
		var body map[string]json.RawMessage
		if err := json.Unmarshal(payload, &body); err != nil {
			return streamErrorFrame{}, false
		}
		errRaw, hasErrField := body["error"]
		hasErr := hasErrField && !isJSONNull(errRaw)
		choicesRaw, hasChoices := body["choices"]
		if !hasChoices {
			if !hasErr {
				// JSON without choices and without error: another stream dialect
				// (Anthropic-style events, usage-only frames) — never judge it.
				return streamErrorFrame{}, false
			}
			if !found {
				frameErr = parseStreamErrorFrame(body, errRaw)
				found = true
			}
			continue
		}
		if streamChoicesHaveContent(choicesRaw) {
			// A frame carrying real content: the stream is a real answer, not a
			// pure error prefix.
			return streamErrorFrame{}, false
		}
		if hasErr && !found {
			frameErr = parseStreamErrorFrame(body, errRaw)
			found = true
		}
	}
	if !found {
		return streamErrorFrame{}, false
	}
	return frameErr, true
}

// streamChoicesHaveContent reports whether an OpenAI-style "choices" array
// carries real content (delta or message text, tool calls, reasoning, or a
// finish_reason). Role-only headers, empty deltas and "choices": [] are not
// content. Unparseable shapes fail open as content.
func streamChoicesHaveContent(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return false
	}
	var choices []struct {
		Delta struct {
			Content          json.RawMessage   `json:"content"`
			ToolCalls        []json.RawMessage `json:"tool_calls"`
			FunctionCall     json.RawMessage   `json:"function_call"`
			ReasoningContent json.RawMessage   `json:"reasoning_content"`
		} `json:"delta"`
		Message struct {
			Content      json.RawMessage   `json:"content"`
			ToolCalls    []json.RawMessage `json:"tool_calls"`
			FunctionCall json.RawMessage   `json:"function_call"`
			Refusal      json.RawMessage   `json:"refusal"`
		} `json:"message"`
		FinishReason json.RawMessage `json:"finish_reason"`
	}
	if err := json.Unmarshal(trimmed, &choices); err != nil {
		return true
	}
	for _, choice := range choices {
		if jsonValuePresent(choice.Delta.Content) || len(choice.Delta.ToolCalls) > 0 ||
			jsonValuePresent(choice.Delta.FunctionCall) || jsonValuePresent(choice.Delta.ReasoningContent) ||
			jsonValuePresent(choice.Message.Content) || len(choice.Message.ToolCalls) > 0 ||
			jsonValuePresent(choice.Message.FunctionCall) || jsonValuePresent(choice.Message.Refusal) ||
			jsonValuePresent(choice.FinishReason) {
			return true
		}
	}
	return false
}

// parseStreamErrorFrame extracts the numeric status and a readable message from
// an error frame payload. A numeric 400-599 status/code the upstream already
// sent wins; otherwise streamErrorStatus infers 429/504/502 from the text.
func parseStreamErrorFrame(body map[string]json.RawMessage, errRaw json.RawMessage) streamErrorFrame {
	out := streamErrorFrame{Status: 502}
	trimmed := bytes.TrimSpace(errRaw)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var errObj map[string]json.RawMessage
		if json.Unmarshal(trimmed, &errObj) == nil {
			out.Status = streamErrorStatus(errObj)
			for _, key := range []string{"status", "code"} {
				if raw, ok := errObj[key]; ok {
					if n, ok := numericHTTPStatusCode(raw); ok {
						out.Status = n
						break
					}
				}
			}
			out.Message = strings.TrimSpace(jsonFieldStrings(errObj, "message", "type", "code"))
			return out
		}
	}
	out.Status = streamErrorStatus(body)
	if raw, ok := body["status"]; ok {
		if n, ok := numericHTTPStatusCode(raw); ok {
			out.Status = n
		}
	}
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		out.Message = strings.TrimSpace(s)
	} else {
		out.Message = strings.TrimSpace(string(trimmed))
	}
	return out
}

// numericHTTPStatusCode parses a numeric or numeric-string 4xx/5xx status.
func numericHTTPStatusCode(raw json.RawMessage) (int, bool) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return 0, false
	}
	var code int
	if raw[0] == '"' {
		var s string
		if json.Unmarshal(raw, &s) != nil {
			return 0, false
		}
		v, err := strconv.Atoi(strings.TrimSpace(s))
		if err != nil {
			return 0, false
		}
		code = v
	} else if json.Unmarshal(raw, &code) != nil {
		return 0, false
	}
	return code, code >= 400 && code <= 599
}
