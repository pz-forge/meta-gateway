package relay_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/relay"
)

func gzipped(t *testing.T, payload string) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer := gzip.NewWriter(&buffer)
	if _, err := writer.Write([]byte(payload)); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return buffer.Bytes()
}

// compressedHeaders is the shape a channel takes when someone adds
// `{"Accept-Encoding": "gzip"}` to its header_override to save bandwidth. The
// name is not on the forbidden list, and once it is set net/http stops
// decompressing for us — the compressed body reaches the gateway verbatim.
func compressedHeaders() http.Header {
	return http.Header{"Accept-Encoding": {"gzip"}}
}

// TestForwardDecodesGzipUpstream covers that case for a plain JSON body:
// metering parses the body to count tokens, so it has to arrive decompressed.
func TestForwardDecodesGzipUpstream(t *testing.T) {
	const payload = `{"id":"cmpl-1","usage":{"prompt_tokens":3,"completion_tokens":5}}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		compressed := gzipped(t, payload)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(compressed)
	}))
	defer server.Close()

	result := relay.New().ForwardWithHeaders(context.Background(), http.MethodPost,
		server.URL, compressedHeaders(), []byte(`{"model":"m"}`))
	if result.Err != nil {
		t.Fatalf("forward: %v", result.Err)
	}
	defer result.Body.Close()

	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(body) != payload {
		t.Fatalf("body = %q, want plain JSON %q", body, payload)
	}
	if got := result.Header.Get("Content-Encoding"); got != "" {
		t.Fatalf("Content-Encoding survived as %q; the body is no longer compressed", got)
	}
	if got := result.Header.Get("Content-Length"); got != "" {
		t.Fatalf("Content-Length = %q; it describes the compressed length and no longer matches", got)
	}
}

// TestForwardDecodesGzipStream is the case that used to fail a whole request:
// forced-stream aggregation reads the upstream SSE stream as text, and there are
// no data: lines in gzip bytes.
func TestForwardDecodesGzipStream(t *testing.T) {
	const payload = "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(gzipped(t, payload))
	}))
	defer server.Close()

	result := relay.New().ForwardWithHeaders(context.Background(), http.MethodPost,
		server.URL, compressedHeaders(), []byte(`{"model":"m","stream":true}`))
	if result.Err != nil {
		t.Fatalf("forward: %v", result.Err)
	}
	defer result.Body.Close()

	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatalf("read stream: %v", err)
	}
	if string(body) != payload {
		t.Fatalf("stream body = %q, want the SSE text %q", body, payload)
	}
	if !strings.Contains(string(body), "[DONE]") {
		t.Fatal("stream lost its [DONE] terminator, aggregation would call it truncated")
	}
}

// TestForwardKeepsBodyWhenEncodingLies makes sure a wrong Content-Encoding
// header cannot eat bytes: no gzip magic means no decoder, body passes through.
func TestForwardKeepsBodyWhenEncodingLies(t *testing.T) {
	const payload = `{"id":"cmpl-2"}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write([]byte(payload))
	}))
	defer server.Close()

	result := relay.New().ForwardWithHeaders(context.Background(), http.MethodPost,
		server.URL, compressedHeaders(), []byte(`{}`))
	if result.Err != nil {
		t.Fatalf("forward: %v", result.Err)
	}
	defer result.Body.Close()

	body, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(body) != payload {
		t.Fatalf("body = %q, want %q", body, payload)
	}
}

// TestForwardLeavesUnsupportedEncodingAlone keeps brotli/zstd pass-through.
func TestForwardLeavesUnsupportedEncodingAlone(t *testing.T) {
	const payload = "not-actually-brotli"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "br")
		_, _ = w.Write([]byte(payload))
	}))
	defer server.Close()

	result := relay.New().ForwardWithHeaders(context.Background(), http.MethodPost,
		server.URL, compressedHeaders(), []byte(`{}`))
	if result.Err != nil {
		t.Fatalf("forward: %v", result.Err)
	}
	defer result.Body.Close()

	body, _ := io.ReadAll(result.Body)
	if string(body) != payload {
		t.Fatalf("body = %q, want %q", body, payload)
	}
	if got := result.Header.Get("Content-Encoding"); got != "br" {
		t.Fatalf("Content-Encoding = %q, want br kept for the client", got)
	}
}

// TestForwardReportsTruncatedGzip ensures a cut-off gzip member surfaces as an
// error instead of a silent clean end of stream, so the truncation path keeps
// seeing a broken answer rather than a short one.
func TestForwardReportsTruncatedGzip(t *testing.T) {
	full := gzipped(t, strings.Repeat("0123456789", 200))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(full[:len(full)/2])
	}))
	defer server.Close()

	result := relay.New().ForwardWithHeaders(context.Background(), http.MethodPost,
		server.URL, compressedHeaders(), []byte(`{}`))
	if result.Err != nil {
		t.Fatalf("forward: %v", result.Err)
	}
	defer result.Body.Close()

	if _, err := io.ReadAll(result.Body); err == nil {
		t.Fatal("expected a read error for a truncated gzip body, got a clean EOF")
	} else if !errors.Is(err, io.ErrUnexpectedEOF) && !strings.Contains(err.Error(), "unexpected EOF") {
		t.Fatalf("err = %v, want unexpected EOF", err)
	}
}

// TestModelsDecodesGzipUpstream keeps model discovery working behind an
// upstream that compresses its answer.
func TestModelsDecodesGzipUpstream(t *testing.T) {
	const payload = `{"data":[{"id":"gpt-4o"},{"id":"gemini-2.5-pro"}]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(gzipped(t, payload))
	}))
	defer server.Close()

	body, err := relay.New().Models(server.URL, "k")
	if err != nil {
		t.Fatalf("models: %v", err)
	}
	if string(body) != payload {
		t.Fatalf("body = %q, want %q", body, payload)
	}
}
