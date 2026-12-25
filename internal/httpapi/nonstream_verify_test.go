package httpapi

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

// A body that arrives in one piece must be buffered whole and shipped unchanged.
func TestBufferSmallBodyComplete(t *testing.T) {
	payload := []byte(`{"choices":[{"message":{"content":"hi"}}]}`)

	data, err, tooLarge := bufferSmallBody(bytes.NewReader(payload), nonStreamVerifyLimit)

	if err != nil || tooLarge {
		t.Fatalf("complete body: err=%v tooLarge=%v", err, tooLarge)
	}
	if !bytes.Equal(data, payload) {
		t.Fatalf("buffered %q, want %q", data, payload)
	}
}

// A response that dies mid-body must surface as an error so the handler can send
// a retryable 502 instead of committing a 200 with half a JSON object.
func TestBufferSmallBodyTruncated(t *testing.T) {
	body := io.MultiReader(
		strings.NewReader(`{"choices":[`),
		errReader{err: io.ErrUnexpectedEOF},
	)

	_, err, tooLarge := bufferSmallBody(body, nonStreamVerifyLimit)

	if tooLarge {
		t.Fatalf("truncated body must not be reported as too large")
	}
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
}

// Over the budget the relay keeps streaming, so the helper must hand back the
// prefix it consumed and say so; the caller stitches it to the remainder.
func TestBufferSmallBodyTooLarge(t *testing.T) {
	payload := bytes.Repeat([]byte("a"), 40)

	data, err, tooLarge := bufferSmallBody(bytes.NewReader(payload), 16)

	if err != nil {
		t.Fatalf("too-large body must not report a read error: %v", err)
	}
	if !tooLarge {
		t.Fatalf("40 bytes over a 16-byte budget must be reported too large")
	}
	if len(data) <= 16 || !bytes.Equal(data, payload[:len(data)]) {
		t.Fatalf("prefix = %d bytes, want the consumed prefix of the payload", len(data))
	}
}

// Reassembling prefix + remainder must reproduce the original bytes, which is
// what the streaming fallback path does.
func TestBufferSmallBodyTooLargeReassembles(t *testing.T) {
	payload := bytes.Repeat([]byte("xyz"), 100)
	reader := bytes.NewReader(payload)

	prefix, err, tooLarge := bufferSmallBody(reader, 32)
	if err != nil || !tooLarge {
		t.Fatalf("setup: err=%v tooLarge=%v", err, tooLarge)
	}

	rest, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("reading remainder: %v", err)
	}
	if !bytes.Equal(append(prefix, rest...), payload) {
		t.Fatalf("prefix+remainder does not reproduce the upstream body")
	}
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }
