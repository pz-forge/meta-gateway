package usage

import (
	"bytes"
	"io"
	"strings"
	"testing"
)

// Every request goes through Tee, and the upstream is a third-party relay we do
// not control: it can stream megabytes with no newline, or answer non-stream with
// a body far larger than any usage object. Neither may be able to pin memory
// proportional to the payload for the lifetime of the connection.
func TestTeeStreamBoundsOversizedLine(t *testing.T) {
	huge := strings.Repeat("x", 8<<20) // 8 MiB, no newline
	payload := huge + "\n" +
		`data: {"usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}}` + "\n\n"
	tee := NewTee(io.NopCloser(strings.NewReader(payload)), true)

	if _, err := io.Copy(io.Discard, tee); err != nil {
		t.Fatalf("copy: %v", err)
	}
	// The oversized line must be dropped, not accumulated.
	if cap(tee.line.Bytes()) > maxSSELineBytes {
		t.Fatalf("line buffer grew past the cap: cap=%d", cap(tee.line.Bytes()))
	}
	if tee.dropLine {
		t.Fatalf("oversized-line state should clear at the next newline")
	}
	// Usage after the oversized line must still be captured.
	got := tee.Tokens()
	if got.PromptTokens != 7 || got.CompletionTokens != 3 {
		t.Fatalf("usage after oversized line lost: %+v", got)
	}
	if err := tee.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

// A body that fits keeps working exactly as before.
func TestTeeStreamKeepsNormalLines(t *testing.T) {
	payload := `data: {"usage":{"prompt_tokens":11,"completion_tokens":4}}` + "\n\n"
	tee := NewTee(io.NopCloser(strings.NewReader(payload)), true)
	if _, err := io.Copy(io.Discard, tee); err != nil {
		t.Fatalf("copy: %v", err)
	}
	got := tee.Tokens()
	if got.PromptTokens != 11 || got.CompletionTokens != 4 {
		t.Fatalf("unexpected tokens: %+v", got)
	}
}

// Non-stream bodies are buffered whole so the JSON can be parsed, which means an
// oversized one has to be abandoned rather than buffered: a trimmed document
// would not parse either, so the only thing buying the memory back would be
// nothing. The response is then recorded without usage, exactly like the
// upstreams that never send a usage block.
func TestTeeNonStreamGivesUpOnOversizedBody(t *testing.T) {
	body := bytes.Repeat([]byte("x"), maxUsageBodyBytes+(2<<20))
	body = append(body, []byte(`{"usage":{"prompt_tokens":21,"completion_tokens":9}}`)...)

	tee := NewTee(io.NopCloser(bytes.NewReader(body)), false)
	if _, err := io.Copy(io.Discard, tee); err != nil {
		t.Fatalf("copy: %v", err)
	}
	if tee.buf.Len() > maxUsageBodyBytes {
		t.Fatalf("buffer exceeded cap: %d", tee.buf.Len())
	}
	if !tee.tooBig {
		t.Fatalf("scanner should have given up on an oversized body")
	}
	if err := tee.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if got := tee.Tokens(); got.Valid() {
		t.Fatalf("oversized body should record no usage, got %+v", got)
	}
}

// A body under the cap keeps parsing exactly as before.
func TestTeeNonStreamParsesNormalBody(t *testing.T) {
	body := []byte(`{"model":"m","usage":{"prompt_tokens":21,"completion_tokens":9,"total_tokens":30}}`)
	tee := NewTee(io.NopCloser(bytes.NewReader(body)), false)
	if _, err := io.Copy(io.Discard, tee); err != nil {
		t.Fatalf("copy: %v", err)
	}
	if err := tee.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	got := tee.Tokens()
	if got.PromptTokens != 21 || got.CompletionTokens != 9 || got.TotalTokens != 30 {
		t.Fatalf("unexpected tokens: %+v", got)
	}
}
