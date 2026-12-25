package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/relay"
)

func TestWriteUpstreamResultMapsInternalTimeouts(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want int
	}{
		{name: "deadline", err: context.DeadlineExceeded, want: 504},
		{name: "canceled", err: context.Canceled, want: 502},
		{name: "model too long", err: proxy.ErrModelTooLong, want: 400},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			writeUpstreamResult(recorder, context.Background(), "request", &relay.Result{Err: test.err}, false, nil, nil, nil)
			if recorder.Code != test.want {
				t.Fatalf("status=%d, want %d", recorder.Code, test.want)
			}
		})
	}
}

func TestWriteUpstreamResultSuppressesClientCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	recorder := httptest.NewRecorder()
	writeUpstreamResult(recorder, ctx, "request", &relay.Result{Err: context.Canceled}, false, nil, nil, nil)
	if recorder.Code != 200 {
		t.Fatalf("client cancellation wrote status=%d, want no response", recorder.Code)
	}
}

// The JSON failure body is all a chat UI ever shows for a non-stream failure,
// so the correlation id has to travel inside the message text. Without it a
// "it broke again" report can only be matched against proxy_logs by timestamp
// and model, which is exactly the lookup that used to take minutes.
func TestWriteUpstreamResultErrorCarriesRequestID(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeUpstreamResult(recorder, context.Background(), "req_corr7f21", &relay.Result{Err: context.DeadlineExceeded}, false, nil, nil, nil)

	if recorder.Code != 504 {
		t.Fatalf("status=%d, want 504", recorder.Code)
	}
	if got := recorder.Header().Get("X-Request-Id"); got != "" {
		// X-Request-Id belongs to the upstream echo patch; the gateway id must
		// not squat on it, otherwise upstream correlation silently breaks.
		t.Fatalf("X-Request-Id=%q, want untouched", got)
	}
	var payload struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil {
		t.Fatalf("body is not JSON (%v): %q", err, recorder.Body.String())
	}
	if want := "upstream request timed out (request_id=req_corr7f21)"; payload.Error != want {
		t.Fatalf("error=%q, want %q", payload.Error, want)
	}
}

// Requests that never got a correlation id must keep the exact legacy body, so
// callers diffing the payload (or fixtures pinned on it) do not churn.
func TestWriteUpstreamResultErrorWithoutRequestIDKeepsLegacyBody(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeUpstreamResult(recorder, context.Background(), "", &relay.Result{Err: proxy.ErrEmptyCompletion}, false, nil, nil, nil)

	if recorder.Code != 502 {
		t.Fatalf("status=%d, want 502", recorder.Code)
	}
	if got := recorder.Header().Get("X-Request-Id"); got != "" {
		t.Fatalf("X-Request-Id=%q, want empty", got)
	}
	if got, want := strings.TrimSpace(recorder.Body.String()), `{"error":"upstream request failed"}`; got != want {
		t.Fatalf("body=%q, want %q", got, want)
	}
}

// The success path is owned by the upstream id echo patch: writeUpstreamResult
// itself must leave X-Request-Id alone so copyResponseHeaders can fill it from
// the upstream response.
func TestWriteUpstreamResultSuccessCarriesRequestIDHeader(t *testing.T) {
	recorder := httptest.NewRecorder()
	writeUpstreamResult(recorder, context.Background(), "req_ok9c11", &relay.Result{
		StatusCode: 200,
		Body:       io.NopCloser(strings.NewReader("ok")),
	}, false, nil, nil, nil)

	if recorder.Code != 200 {
		t.Fatalf("status=%d, want 200", recorder.Code)
	}
	if got := recorder.Header().Get("X-Request-Id"); got != "" {
		t.Fatalf("X-Request-Id=%q, want untouched (owned by upstream echo)", got)
	}
	if recorder.Body.String() != "ok" {
		t.Fatalf("body=%q, want ok", recorder.Body.String())
	}
}

func TestWriteUpstreamResultNormalizesInvalidStatus(t *testing.T) {
	for _, status := range []int{0, 1000} {
		t.Run("status-"+strconv.Itoa(status), func(t *testing.T) {
			recorder := httptest.NewRecorder()
			writeUpstreamResult(recorder, context.Background(), "request", &relay.Result{
				StatusCode: status,
				Body:       io.NopCloser(strings.NewReader("")),
			}, false, nil, nil, nil)
			if recorder.Code != 502 {
				t.Fatalf("status=%d, want 502", recorder.Code)
			}
		})
	}
}
