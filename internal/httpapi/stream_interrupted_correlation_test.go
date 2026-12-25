package httpapi

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/proxy"
)

// A broken stream is the one failure the end user actually sees: the chat UI
// swallows the status code and headers, so the injected frame has to carry the
// correlation id itself. These tests pin both halves of that contract: the
// frame stays byte-identical when there is no id (no churn for callers that
// never set one) and stays parseable JSON once the hint is appended.
func TestStreamInterruptedFrameWithoutIDIsUnchanged(t *testing.T) {
	cases := map[string]struct {
		req  proxy.Request
		want []byte
	}{
		"openai": {
			req:  proxy.Request{OpenAIPath: "chat/completions"},
			want: streamInterruptedSSEFrame,
		},
		"anthropic": {
			req:  proxy.Request{OpenAIPath: "messages", DownstreamProtocol: "anthropic"},
			want: streamInterruptedAnthropicFrame,
		},
		"responses": {
			req:  proxy.Request{OpenAIPath: "responses"},
			want: streamInterruptedResponsesFrame,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			got := streamInterruptedFrame(tc.req, "")
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("frame without id = %q, want %q", got, tc.want)
			}
			if bytes.Contains(got, []byte("request_id")) {
				t.Fatalf("frame without id leaks an empty hint: %q", got)
			}
		})
	}
}

func TestStreamInterruptedFrameCarriesCorrelationID(t *testing.T) {
	reqs := map[string]proxy.Request{
		"openai":    {OpenAIPath: "chat/completions"},
		"anthropic": {OpenAIPath: "messages", DownstreamProtocol: "anthropic"},
		"responses": {OpenAIPath: "responses"},
	}
	for name, req := range reqs {
		t.Run(name, func(t *testing.T) {
			const id = "req_9f2c4d1a"
			got := streamInterruptedFrame(req, id)
			if !strings.Contains(string(got), "(request_id="+id+")") {
				t.Fatalf("frame lost the request hint: %q", got)
			}
			if !strings.Contains(string(got), interruptionMessage) {
				t.Fatalf("frame lost the plain reason: %q", got)
			}
			assertFrameIsJSON(t, got)
		})
	}
}

// Client supplied ids are sanitised before they reach here, but the frame is
// assembled as text, so quoting must hold even for a hostile value: a frame
// that stops parsing as JSON would turn a diagnosable truncation into a second
// confusing error on the client side.
func TestStreamInterruptedFrameEscapesHostileID(t *testing.T) {
	req := proxy.Request{OpenAIPath: "chat/completions"}
	got := streamInterruptedFrame(req, "a\"b\\c")
	assertFrameIsJSON(t, got)
	if strings.Contains(string(got), `request_id=a"`) {
		t.Fatalf("hostile id was not escaped: %q", got)
	}
}

func assertFrameIsJSON(t *testing.T, frame []byte) {
	t.Helper()
	var payload string
	for _, line := range strings.Split(string(frame), "\n") {
		if strings.HasPrefix(line, "data: ") {
			payload = strings.TrimPrefix(line, "data: ")
			break
		}
	}
	if payload == "" {
		t.Fatalf("frame has no data line: %q", frame)
	}
	var decoded any
	if err := json.Unmarshal([]byte(payload), &decoded); err != nil {
		t.Fatalf("frame payload is not JSON (%v): %q", err, payload)
	}
}
