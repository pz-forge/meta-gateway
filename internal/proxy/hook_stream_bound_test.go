package proxy

import (
	"bufio"
	"bytes"
	"io"
	"strings"
	"testing"
)

func TestReadSSEFrameBoundsSingleLongLine(t *testing.T) {
	// No newline until well past the limit and past bufio's internal buffer.
	blob := "data: " + strings.Repeat("a", 200000) + "\n\n"
	r := bufio.NewReader(strings.NewReader(blob))
	raw, lines, oversized, err := readSSEFrame(r, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if !oversized {
		t.Fatal("long line was not treated as oversized")
	}
	if len(lines) != 1 {
		t.Fatalf("lines = %d, want 1", len(lines))
	}
	if len(raw) > 1024+64*1024 {
		t.Fatalf("buffered %d bytes past a 1024 byte budget", len(raw))
	}
	restOut, _ := io.ReadAll(r)
	if !bytes.Equal(append(append([]byte{}, raw...), restOut...), []byte(blob)) {
		t.Fatalf("passthrough lost bytes: %d + %d != %d", len(raw), len(restOut), len(blob))
	}
}
