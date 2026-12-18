package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
)

// Anthropic error envelope middleware.
//
// Anthropic SDKs (and agents built on them, Claude Code included) classify a
// failed request from the JSON body:
//
//	{"type":"error","error":{"type":"not_found_error","message":"..."}}
//
// The gateway's own errors are written as flat {"error":"..."} and upstream
// errors may arrive in OpenAI or new-api shapes, so an Anthropic-native client
// could not tell an invalid request from a rate limit or an auth failure (the
// conformance suite flags a plain 401/404 as unparseable). This middleware
// rewrites error responses (status >= 400) on the Anthropic surface
// (/v1/messages, /v1/messages/count_tokens, ...) into that envelope; successful
// responses and SSE streams pass through untouched.

// maxAnthropicErrorBody caps the buffered error body; upstream HTML error
// pages are not forwarded verbatim into the envelope.
const maxAnthropicErrorBody = 16 << 10

// maxAnthropicErrorMessage caps the message field (in runes).
const maxAnthropicErrorMessage = 2048

// anthropicErrorEnvelopeMiddleware wraps the /v1 router so every error
// response on the Anthropic surface carries Anthropic's error shape.
func anthropicErrorEnvelopeMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isAnthropicPath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		aw := &anthropicErrorWriter{ResponseWriter: w}
		next.ServeHTTP(aw, r)
		aw.finish()
	})
}

func isAnthropicPath(path string) bool {
	path = strings.TrimPrefix(path, "/v1")
	return path == "/messages" || strings.HasPrefix(path, "/messages/")
}

// anthropicErrorWriter delays error responses (status >= 400) so finish can
// re-encode their bodies. Any other status is forwarded immediately, which
// keeps SSE streaming on the fast path.
type anthropicErrorWriter struct {
	http.ResponseWriter
	status    int
	intercept bool
	body      bytes.Buffer
}

func (w *anthropicErrorWriter) WriteHeader(code int) {
	if w.status != 0 {
		return
	}
	w.status = code
	if code >= 400 {
		w.intercept = true
		return
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *anthropicErrorWriter) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	if w.intercept {
		if room := maxAnthropicErrorBody - w.body.Len(); room > 0 {
			if len(p) > room {
				w.body.Write(p[:room])
			} else {
				w.body.Write(p)
			}
		}
		return len(p), nil
	}
	return w.ResponseWriter.Write(p)
}

func (w *anthropicErrorWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// Unwrap lets http.ResponseController reach the underlying writer on the SSE
// path.
func (w *anthropicErrorWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *anthropicErrorWriter) finish() {
	if !w.intercept {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Del("Content-Length")
	// The body was re-encoded as plain JSON; a stale Content-Encoding from the
	// original error response would make the client try to decode it again.
	w.Header().Del("Content-Encoding")
	w.Header().Del("Content-Range")
	w.ResponseWriter.WriteHeader(w.status)
	_, _ = w.ResponseWriter.Write(anthropicErrorEnvelopeBody(w.status, w.body.Bytes()))
}

type anthropicErrorBody struct {
	Type  string `json:"type"`
	Error struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

// anthropicErrorEnvelopeBody converts an arbitrary error body (flat gateway
// error, OpenAI error object, new-api error, plain text) into Anthropic's
// envelope. A body that already is a valid Anthropic envelope is relayed
// verbatim.
func anthropicErrorEnvelopeBody(status int, raw []byte) []byte {
	trimmed := bytes.TrimSpace(raw)
	message, hint, already := parseErrorBody(trimmed)
	if already {
		return trimmed
	}
	if message == "" {
		message = http.StatusText(status)
	}
	message = truncateErrorMessage(collapseWhitespace(message))

	var env anthropicErrorBody
	env.Type = "error"
	env.Error.Type = anthropicErrorType(status, hint)
	env.Error.Message = message
	out, err := json.Marshal(env)
	if err != nil {
		return []byte(`{"type":"error","error":{"type":"api_error","message":"request failed"}}`)
	}
	return out
}

// parseErrorBody extracts a human message and a candidate error-type hint from
// an error body. already reports that the body is a valid Anthropic error
// envelope and can be relayed unchanged.
func parseErrorBody(raw []byte) (message, hint string, already bool) {
	if len(raw) == 0 {
		return "", "", false
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		if isMostlyText(raw) {
			return string(raw), "", false
		}
		return "", "", false
	}
	if jsonString(top["type"]) == "error" {
		var inner struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		}
		if json.Unmarshal(top["error"], &inner) == nil && isAnthropicErrorType(inner.Type) {
			if msg := strings.TrimSpace(inner.Message); msg != "" {
				return msg, inner.Type, true
			}
			return "", inner.Type, false
		}
	}
	if errRaw, ok := top["error"]; ok {
		var obj struct {
			Message string          `json:"message"`
			Type    string          `json:"type"`
			Code    json.RawMessage `json:"code"`
			Status  string          `json:"status"`
		}
		if json.Unmarshal(errRaw, &obj) == nil && (obj.Message != "" || obj.Type != "") {
			hint = firstNonEmpty(obj.Type, jsonScalarString(obj.Code), obj.Status)
			return strings.TrimSpace(obj.Message), hint, false
		}
		if s := jsonString(errRaw); s != "" {
			return s, "", false
		}
	}
	if msg := jsonString(top["message"]); msg != "" {
		return msg, jsonString(top["type"]), false
	}
	if msg := jsonString(top["detail"]); msg != "" {
		return msg, "", false
	}
	return "", "", false
}

// anthropicErrorType maps an HTTP status (and, when usable, an upstream type
// hint) onto one of Anthropic's documented error types.
func anthropicErrorType(status int, hint string) string {
	if isAnthropicErrorType(hint) {
		return hint
	}
	switch status {
	case http.StatusBadRequest:
		return "invalid_request_error"
	case http.StatusUnauthorized:
		return "authentication_error"
	case http.StatusForbidden:
		return "permission_error"
	case http.StatusNotFound:
		return "not_found_error"
	case http.StatusRequestEntityTooLarge:
		return "request_too_large"
	case http.StatusTooManyRequests, http.StatusPaymentRequired:
		return "rate_limit_error"
	case 529:
		return "overloaded_error"
	}
	if status >= 500 {
		return "api_error"
	}
	return "invalid_request_error"
}

func isAnthropicErrorType(t string) bool {
	switch t {
	case "invalid_request_error", "authentication_error", "permission_error",
		"not_found_error", "request_too_large", "rate_limit_error",
		"api_error", "overloaded_error":
		return true
	}
	return false
}

func jsonString(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) != nil {
		return ""
	}
	return strings.TrimSpace(s)
}

func jsonScalarString(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return ""
	}
	switch t := v.(type) {
	case string:
		return strings.TrimSpace(t)
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64)
	}
	return ""
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v = strings.TrimSpace(v); v != "" {
			return v
		}
	}
	return ""
}

func isMostlyText(b []byte) bool {
	for _, c := range b {
		if (c < 0x20 && c != '\n' && c != '\r' && c != '\t') || c == 0x7f {
			return false
		}
	}
	return true
}

func collapseWhitespace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func truncateErrorMessage(s string) string {
	if len(s) <= maxAnthropicErrorMessage {
		return s
	}
	runes := []rune(s)
	if len(runes) > maxAnthropicErrorMessage {
		runes = runes[:maxAnthropicErrorMessage]
	}
	return string(runes) + "…"
}
