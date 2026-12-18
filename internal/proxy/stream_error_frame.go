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
	eof     bool
	readErr error
}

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
		buf := make([]byte, 32*1024)
		k, err := n.src.Read(buf)
		if k > 0 {
			n.raw = append(n.raw, buf[:k]...)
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
	for {
		idx, sepLen := sseEventBoundary(n.raw)
		if idx < 0 {
			break
		}
		event := n.raw[:idx]
		sep := n.raw[idx : idx+sepLen]
		n.out = append(n.out, n.processEvent(event, sep)...)
		n.raw = n.raw[idx+sepLen:]
	}
	if final && len(n.raw) > 0 {
		n.out = append(n.out, n.processEvent(n.raw, nil)...)
		n.raw = nil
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

func (n *streamErrorNormalizer) processEvent(event, sep []byte) []byte {
	rawEvent := make([]byte, 0, len(event)+len(sep))
	rawEvent = append(rawEvent, event...)
	rawEvent = append(rawEvent, sep...)

	payload, ok := singleDataPayload(event)
	if !ok || payload == "[DONE]" {
		return rawEvent
	}
	normalized, changed := normalizeStreamErrorPayload([]byte(payload))
	if !changed {
		return rawEvent
	}
	out := make([]byte, 0, len(normalized)+len(sep)+8)
	out = append(out, "data: "...)
	out = append(out, normalized...)
	out = append(out, sep...)
	return out
}

// singleDataPayload extracts the payload of an SSE event that consists of
// exactly one data line (plus blank lines). Any other shape - comments, event:
// lines, multiple data lines - is reported as not handled so it stays untouched.
func singleDataPayload(event []byte) (string, bool) {
	payload := ""
	dataLines := 0
	for _, line := range bytes.Split(event, []byte("\n")) {
		line = bytes.TrimSuffix(line, []byte("\r"))
		if len(line) == 0 {
			continue
		}
		if !bytes.HasPrefix(line, []byte("data:")) {
			return "", false
		}
		dataLines++
		if dataLines > 1 {
			return "", false
		}
		payload = strings.TrimPrefix(string(line[len("data:"):]), " ")
	}
	return payload, dataLines == 1
}

// normalizeStreamErrorPayload inspects one SSE data payload. It only rewrites a
// JSON object whose "error" field is non-null and carries no numeric HTTP
// status of its own; everything else is returned unchanged.
func normalizeStreamErrorPayload(payload []byte) ([]byte, bool) {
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
