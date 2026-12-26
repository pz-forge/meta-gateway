package proxy

import (
	"io"
	"strings"
	"testing"
	"time"
)

// Streams are a hot path, so the idle-guard body must not allocate a fresh
// copy of the read buffer for every chunk. It reuses one owned buffer, and
// drops it only when a read is lost to the timeout (the abandoned reader
// goroutine may still be writing into it).

type idleChunkReader struct {
	chunks []string
	closed bool
}

func (r *idleChunkReader) Read(p []byte) (int, error) {
	if len(r.chunks) == 0 {
		return 0, io.EOF
	}
	n := copy(p, r.chunks[0])
	r.chunks = r.chunks[1:]
	return n, nil
}

func (r *idleChunkReader) Close() error {
	r.closed = true
	return nil
}

func TestIdleTimeoutBodyReusesItsReadBuffer(t *testing.T) {
	source := &idleChunkReader{chunks: []string{"first chunk", "second chunk"}}
	body := &idleTimeoutBody{ReadCloser: source, timeout: time.Second}

	p := make([]byte, 64)
	if _, err := body.Read(p); err != nil {
		t.Fatalf("first read: %v", err)
	}
	first := &body.buf[0]
	if _, err := body.Read(p); err != nil {
		t.Fatalf("second read: %v", err)
	}
	if len(body.buf) == 0 || &body.buf[0] != first {
		t.Fatalf("read buffer was reallocated between chunks")
	}
	if got := string(p[:12]); got != "second chunk" {
		t.Fatalf("read = %q, want the second chunk", got)
	}
}

func TestIdleTimeoutBodyDropsItsBufferOnTimeout(t *testing.T) {
	release := make(chan struct{})
	source := &blockingReader{release: release}
	body := &idleTimeoutBody{ReadCloser: source, timeout: 20 * time.Millisecond}

	if _, err := body.Read(make([]byte, 32)); err == nil || !strings.Contains(err.Error(), "idle for") {
		t.Fatalf("err = %v, want the idle timeout", err)
	}
	if body.buf != nil {
		t.Fatalf("buffer kept after the timeout; the abandoned reader can still write into it")
	}
	close(release)
	if !source.closed {
		t.Fatalf("the body was not closed on timeout")
	}
}

type blockingReader struct {
	release chan struct{}
	closed  bool
}

func (r *blockingReader) Read(p []byte) (int, error) {
	<-r.release
	return 0, io.EOF
}

func (r *blockingReader) Close() error {
	r.closed = true
	return nil
}
