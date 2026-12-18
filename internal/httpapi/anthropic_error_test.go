package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type anthropicErrorTestEnvelope struct {
	Type  string `json:"type"`
	Error struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

func runAnthropicErrorMiddleware(path string, handler http.HandlerFunc) *httptest.ResponseRecorder {
	mw := anthropicErrorEnvelopeMiddleware(handler)
	req := httptest.NewRequest(http.MethodPost, path, nil)
	rec := httptest.NewRecorder()
	mw.ServeHTTP(rec, req)
	return rec
}

func decodeAnthropicError(t *testing.T, rec *httptest.ResponseRecorder) anthropicErrorTestEnvelope {
	t.Helper()
	var env anthropicErrorTestEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("error body is not JSON: %v (%q)", err, rec.Body.String())
	}
	return env
}

func TestAnthropicErrorEnvelopeRewritesLocalFlatError(t *testing.T) {
	rec := runAnthropicErrorMiddleware("/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "no eligible channel for model foo")
	})
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content-type = %q, want application/json", ct)
	}
	env := decodeAnthropicError(t, rec)
	if env.Type != "error" || env.Error.Type != "not_found_error" {
		t.Fatalf("envelope = %+v, want type=error error.type=not_found_error", env)
	}
	if env.Error.Message != "no eligible channel for model foo" {
		t.Fatalf("message = %q", env.Error.Message)
	}
}

func TestAnthropicErrorEnvelopeMapsStatuses(t *testing.T) {
	cases := []struct {
		status int
		want   string
	}{
		{http.StatusUnauthorized, "authentication_error"},
		{http.StatusForbidden, "permission_error"},
		{http.StatusBadRequest, "invalid_request_error"},
		{http.StatusTooManyRequests, "rate_limit_error"},
		{http.StatusInternalServerError, "api_error"},
		{529, "overloaded_error"},
	}
	for _, tc := range cases {
		rec := runAnthropicErrorMiddleware("/v1/messages", func(w http.ResponseWriter, r *http.Request) {
			writeError(w, tc.status, "nope")
		})
		if rec.Code != tc.status {
			t.Fatalf("status %d: got %d", tc.status, rec.Code)
		}
		env := decodeAnthropicError(t, rec)
		if env.Type != "error" || env.Error.Type != tc.want || env.Error.Message != "nope" {
			t.Fatalf("status %d: envelope = %+v, want error.type=%s", tc.status, env, tc.want)
		}
	}
}

func TestAnthropicErrorEnvelopeKeepsAnthropicEnvelope(t *testing.T) {
	body := `{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}`
	rec := runAnthropicErrorMiddleware("/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(529)
		_, _ = w.Write([]byte(body))
	})
	if rec.Code != 529 {
		t.Fatalf("status = %d, want 529", rec.Code)
	}
	if rec.Body.String() != body {
		t.Fatalf("body = %q, want passthrough %q", rec.Body.String(), body)
	}
}

func TestAnthropicErrorEnvelopeTranslatesOpenAIError(t *testing.T) {
	body := `{"error":{"message":"Invalid API key","type":"invalid_request_error","code":"invalid_api_key"}}`
	rec := runAnthropicErrorMiddleware("/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(body))
	})
	env := decodeAnthropicError(t, rec)
	if env.Error.Type != "invalid_request_error" || env.Error.Message != "Invalid API key" {
		t.Fatalf("envelope = %+v", env)
	}
}

func TestAnthropicErrorEnvelopeTranslatesNewAPIError(t *testing.T) {
	body := `{"error":{"code":"model_not_found","message":"No available channel for model foo under group default","type":"new_api_error"}}`
	rec := runAnthropicErrorMiddleware("/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(body))
	})
	env := decodeAnthropicError(t, rec)
	if env.Error.Type != "api_error" {
		t.Fatalf("error.type = %q, want api_error", env.Error.Type)
	}
	if env.Error.Message != "No available channel for model foo under group default" {
		t.Fatalf("message = %q", env.Error.Message)
	}
}

func TestAnthropicErrorEnvelopeWrapsPlainText(t *testing.T) {
	rec := runAnthropicErrorMiddleware("/v1/messages/count_tokens", func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "404 page not found", http.StatusNotFound)
	})
	env := decodeAnthropicError(t, rec)
	if env.Error.Type != "not_found_error" || env.Error.Message != "404 page not found" {
		t.Fatalf("envelope = %+v", env)
	}
}

func TestAnthropicErrorEnvelopeDropsStaleBodyHeaders(t *testing.T) {
	rec := runAnthropicErrorMiddleware("/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Range", "bytes 0-9/10")
		w.Header().Set("Content-Length", "10")
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("plain failure"))
	})
	env := decodeAnthropicError(t, rec)
	if env.Error.Type != "api_error" || env.Error.Message != "plain failure" {
		t.Fatalf("envelope = %+v", env)
	}
	for _, header := range []string{"Content-Encoding", "Content-Range", "Content-Length"} {
		if got := rec.Header().Get(header); got != "" {
			t.Fatalf("%s header leaked: %q", header, got)
		}
	}
}

func TestAnthropicErrorEnvelopeIgnoresOtherPaths(t *testing.T) {
	rec := runAnthropicErrorMiddleware("/v1/chat/completions", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "no eligible channel")
	})
	if got := strings.TrimSpace(rec.Body.String()); got != `{"error":"no eligible channel"}` {
		t.Fatalf("body = %q, want unchanged flat error", got)
	}
}

func TestAnthropicErrorEnvelopePassesThroughStreamingSuccess(t *testing.T) {
	rec := runAnthropicErrorMiddleware("/v1/messages", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("wrapped writer lost http.Flusher")
		}
		flusher.Flush()
		_, _ = w.Write([]byte("event: message_start\ndata: {}\n\n"))
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content-type = %q, want text/event-stream", ct)
	}
	if !rec.Flushed {
		t.Fatal("flush was not forwarded to the underlying writer")
	}
	if !strings.Contains(rec.Body.String(), "event: message_start") {
		t.Fatalf("body = %q", rec.Body.String())
	}
}
