package proxy

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// blockingBody is an upstream body that answers 200 and then hangs (half-open
// connection): Read blocks until Close unblocks it, exactly like an http
// response body whose peer went away.
type blockingBody struct {
	closed   chan struct{}
	once     sync.Once
	didClose bool
}

func newBlockingBody() *blockingBody {
	return &blockingBody{closed: make(chan struct{})}
}

func (b *blockingBody) Read([]byte) (int, error) {
	<-b.closed
	return 0, io.ErrClosedPipe
}

func (b *blockingBody) Close() error {
	b.once.Do(func() {
		b.didClose = true
		close(b.closed)
	})
	return nil
}

// closeRecorder records whether the peek closed the body while still serving
// the given payload.
type closeRecorder struct {
	io.Reader
	closed bool
}

func (c *closeRecorder) Close() error {
	c.closed = true
	return nil
}

// TestPeekStreamStartTimeoutFailsOverOnSilence verifies that a stream that
// stays silent past the deadline is reported as a first-byte timeout (the
// candidate loop then fails over) instead of blocking forever.
func TestPeekStreamStartTimeoutFailsOverOnSilence(t *testing.T) {
	body := newBlockingBody()
	started := time.Now()
	_, _, err := peekStreamStartWithTimeout(context.Background(), body, 120*time.Millisecond)
	if err == nil {
		t.Fatal("expected first-byte timeout error")
	}
	if !strings.Contains(err.Error(), "first byte timeout") {
		t.Fatalf("unexpected error: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("timeout took too long: %v", elapsed)
	}
}

// TestPeekStreamStartClosesBodyOnTimeout pins the contract the candidate loop
// relies on: on timeout the peek owns the body and must close it, otherwise the
// pending Read goroutine (and with it the upstream connection) is never
// released — one leaked connection per silent upstream per request.
func TestPeekStreamStartClosesBodyOnTimeout(t *testing.T) {
	body := newBlockingBody()
	if _, _, err := peekStreamStartWithTimeout(context.Background(), body, 80*time.Millisecond); err == nil {
		t.Fatal("expected first-byte timeout error")
	}
	if !body.didClose {
		t.Fatal("timeout path must close the upstream body")
	}
}

// TestPeekStreamStartKeepsBodyOnSuccess pins the other half: a successful peek
// hands the still-readable stream back to the caller, so the peek itself must
// not close it.
func TestPeekStreamStartKeepsBodyOnSuccess(t *testing.T) {
	body := &closeRecorder{Reader: strings.NewReader(
		"data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"},\"index\":0}]}\n\n")}
	prefix, silent, err := peekStreamStartWithTimeout(context.Background(), body, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if silent {
		t.Fatal("content stream must not be silent")
	}
	if !strings.Contains(string(prefix), "Hello") {
		t.Fatalf("prefix must include the content frame, got: %s", prefix)
	}
	if body.closed {
		t.Fatal("success path must leave the body open for the caller")
	}
}

// TestPeekStreamStartStopsOnClientCancel verifies a cancelled request does not
// keep the upstream attempt alive for the rest of the first-byte budget: the
// peek must return as soon as the context is cancelled, close the upstream
// body, and surface context.Canceled so the attempt walk records it as a
// client-side abort instead of a first-byte timeout.
func TestPeekStreamStartStopsOnClientCancel(t *testing.T) {
	body := newBlockingBody()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	started := time.Now()
	_, _, err := peekStreamStartWithTimeout(ctx, body, 30*time.Second)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("cancel must end the peek promptly, took %v", elapsed)
	}
	if !body.didClose {
		t.Fatal("cancel path must close the upstream body")
	}
}

// TestPeekStreamStartCommitsOnRoleHeader verifies a leading role-header frame
// keeps the peek reading instead of committing an empty answer, and that it
// commits as soon as real content arrives.
func TestPeekStreamStartCommitsOnRoleHeader(t *testing.T) {
	body := io.NopCloser(strings.NewReader(
		"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"},\"index\":0}]}\n\n" +
			"data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"},\"index\":0}]}\n\n"))
	started := time.Now()
	prefix, silent, err := peekStreamStartWithTimeout(context.Background(), body, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if silent {
		t.Fatal("content stream must not be silent")
	}
	if !strings.Contains(string(prefix), "Hello") {
		t.Fatalf("prefix must include the content frame, got: %s", prefix)
	}
	if time.Since(started) > time.Second {
		t.Fatal("fast path was slow")
	}
}
