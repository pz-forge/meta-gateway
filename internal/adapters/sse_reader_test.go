package adapters

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestReadSSELineBounded(t *testing.T) {
	r := bufio.NewReader(strings.NewReader("data: hi\nnext"))
	line, err := ReadSSELine(r, 64)
	if err != nil || string(line) != "data: hi\n" {
		t.Fatalf("line=%q err=%v", line, err)
	}
	rest, err := ReadSSELine(r, 64)
	if !errors.Is(err, io.EOF) || string(rest) != "next" {
		t.Fatalf("tail=%q err=%v", rest, err)
	}

	// Larger than bufio's internal buffer: must stop at the cap without
	// buffering the whole blob, and leave the remainder readable.
	blob := "x" + strings.Repeat("a", 200000) + "\n"
	r2 := bufio.NewReader(strings.NewReader(blob))
	part, err := ReadSSELine(r2, 5000)
	if !errors.Is(err, ErrSSELineTooLong) {
		t.Fatalf("err=%v, want ErrSSELineTooLong", err)
	}
	if len(part) > 5000+64*1024 {
		t.Fatalf("buffered %d bytes past a 5000 byte cap", len(part))
	}
	tail, _ := io.ReadAll(r2)
	if len(part)+len(tail) != len(blob) || !bytes.Equal(append(part, tail...), []byte(blob)) {
		t.Fatalf("bytes lost: part=%d tail=%d blob=%d", len(part), len(tail), len(blob))
	}
}

func TestSSEFrameReaderRejectsOversizedLine(t *testing.T) {
	huge := "data: " + strings.Repeat("a", MaxSSELineBytes+1024) + "\n\n"
	reader := newSSEFrameReader(strings.NewReader(huge), false)
	if _, _, err := reader.next(); !errors.Is(err, ErrSSELineTooLong) {
		t.Fatalf("err=%v, want ErrSSELineTooLong", err)
	}
}

func TestGeminiStreamRejectsOversizedLine(t *testing.T) {
	huge := "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"" + strings.Repeat("a", MaxSSELineBytes+1024) + "\"}]}}]}\n\n"
	stream := NewGeminiToOpenAIStream(io.NopCloser(strings.NewReader(huge)))
	if _, err := io.ReadAll(stream); !errors.Is(err, ErrSSELineTooLong) {
		t.Fatalf("err=%v, want ErrSSELineTooLong", err)
	}
}
