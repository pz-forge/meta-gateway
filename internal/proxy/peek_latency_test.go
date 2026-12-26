package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/relay"
)

// slowErrorReader answers the first read only after a delay, which is exactly
// what a stream that opens and then stalls looks like to the first-byte peek.
type slowErrorReader struct {
	delay time.Duration
	err   error
}

func (r slowErrorReader) Read([]byte) (int, error) {
	time.Sleep(r.delay)
	return 0, r.err
}

func (r slowErrorReader) Close() error { return nil }

// A stream attempt killed by the first-byte peek really held the request for
// header latency plus the peek wait. Recording only the header latency made a
// 42s attempt show up as 11.9s in production, with no total_ms on anything but
// the last attempt to correct it.
func TestPeekFailureRecordsTheFirstByteWait(t *testing.T) {
	const wait = 220 * time.Millisecond
	upstream := &queuedRelay{results: []*relay.Result{
		{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       slowErrorReader{delay: wait, err: errors.New("stream closed before first byte")},
		},
		{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")),
		},
	}}
	service, db, _, _ := setupProxy(t, upstream)
	service.channelRetryTimes.Store(0)

	body, _ := json.Marshal(map[string]any{
		"model": "model", "messages": []map[string]string{{"role": "user", "content": "hi"}},
	})
	result, _ := service.ForwardWithMeta(context.Background(), Request{
		RequestID: "req-peek-wait",
		Model:     "model", Method: http.MethodPost, OpenAIPath: "chat/completions",
		Body: body, ContentType: "application/json", Stream: true,
	})
	if result == nil || result.Err != nil {
		t.Fatalf("stream retry did not succeed: %+v", result)
	}
	if len(upstream.calls) != 2 {
		t.Fatalf("calls = %d, want 2", len(upstream.calls))
	}
	if result.Body != nil {
		_ = result.Body.Close()
	}

	logs, err := db.ProxyLog.List(10)
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, entry := range logs {
		for _, attempt := range entry.Attempts {
			if !strings.Contains(attempt.ErrorDetail, "closed before first byte") {
				continue
			}
			found = true
			if attempt.LatencyMs < int(wait.Milliseconds()) {
				t.Fatalf("attempt latency_ms = %d, want at least the %d ms first-byte wait", attempt.LatencyMs, wait.Milliseconds())
			}
		}
	}
	if !found {
		t.Fatalf("no attempt recorded the peek failure: %+v", logs)
	}
}
