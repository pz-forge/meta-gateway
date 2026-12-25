package proxy

import (
	"bytes"
	"io"
	"testing"
)

// TestStreamErrorNormalizerBoundsUnterminatedBuffer covers an upstream that
// streams without the blank-line event separator (data lines separated by a
// single newline, or a plain body returned for a stream request). Before the
// cap the normalizer buffered the whole response in n.raw; now it flushes what
// it has, switches to verbatim pass-through and keeps the buffer bounded.
func TestStreamErrorNormalizerBoundsUnterminatedBuffer(t *testing.T) {
	line := []byte(`data: {"choices":[{"index":0,"delta":{"content":"x"}}]}` + "\n")
	total := maxBufferedEventBytes + len(line)*10
	data := bytes.Repeat(line, total/len(line)+1)

	sn := normalizeStreamErrorFrames(io.NopCloser(bytes.NewReader(data))).(*streamErrorNormalizer)
	got, err := io.ReadAll(sn)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("output changed: got %d bytes, want %d (each %d bytes)", len(got), len(data), len(line))
	}
	if !sn.passthrough {
		t.Fatalf("normalizer never switched to pass-through after %d bytes without an event boundary", len(data))
	}
	if cap(sn.raw) > 2*maxBufferedEventBytes {
		t.Fatalf("unterminated buffer grew to cap %d, want <= %d", cap(sn.raw), 2*maxBufferedEventBytes)
	}
}

// TestStreamErrorNormalizerPassThroughStillForwardsErrorFrames documents the
// degraded behaviour after the cap: remaining bytes are copied verbatim, so a
// late error frame is no longer rewritten (it is still delivered intact).
func TestStreamErrorNormalizerPassThroughStillForwardsErrorFrames(t *testing.T) {
	line := []byte(`data: {"choices":[{"index":0,"delta":{"content":"x"}}]}` + "\n")
	data := append(bytes.Repeat(line, maxBufferedEventBytes/len(line)+5),
		[]byte("data: {\"error\":{\"message\":\"boom\"}}\n\n")...)

	sn := normalizeStreamErrorFrames(io.NopCloser(bytes.NewReader(data))).(*streamErrorNormalizer)
	got, err := io.ReadAll(sn)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("pass-through stream was modified (%d bytes in, %d out)", len(data), len(got))
	}
}
