package proxy

import (
	"encoding/json"
	"io"
	"strings"
	"testing"
)

// stepReader hands out its data in fixed-size pieces so tests can prove the
// normalizer's event splitting survives arbitrary read boundaries.
type stepReader struct {
	data []byte
	step int
}

func (r *stepReader) Read(p []byte) (int, error) {
	if len(r.data) == 0 {
		return 0, io.EOF
	}
	k := r.step
	if k <= 0 || k > len(r.data) {
		k = len(r.data)
	}
	if k > len(p) {
		k = len(p)
	}
	copy(p, r.data[:k])
	r.data = r.data[k:]
	return k, nil
}

func (r *stepReader) Close() error { return nil }

func runStreamErrorNormalizer(t *testing.T, input string, step int) string {
	t.Helper()
	out, err := io.ReadAll(normalizeStreamErrorFrames(&stepReader{data: []byte(input), step: step}))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(out)
}

func TestStreamErrorNormalizerPassesCleanStreamByteForByte(t *testing.T) {
	input := "data: {\"id\":\"c1\",\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}],\"error\":null}\n\n" +
		"data: {\"id\":\"c1\",\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
		"data: [DONE]\n\n"
	for _, step := range []int{1, 5, 64, 4096} {
		if got := runStreamErrorNormalizer(t, input, step); got != input {
			t.Fatalf("step=%d: clean stream changed:\n got %q\nwant %q", step, got, input)
		}
	}
}

func TestStreamErrorNormalizerLeavesNonErrorEventsAlone(t *testing.T) {
	events := []string{
		"data: not json at all\n\n",
		"data: {\"error\":null,\"choices\":[]}\n\n",
		"data: {\"choices\":[{\"delta\":{\"content\":\"x\"},\"finish_reason\":null}]}\n\n",
		"data: [DONE]\n\n",
		": keepalive\n\n",
		"event: message\ndata: {\"error\":{\"message\":\"x\"}}\n\n",
		"data: {\"error\":{\"message\":\"x\"}}\ndata: {\"more\":1}\n\n",
	}
	for _, ev := range events {
		if got := runStreamErrorNormalizer(t, ev, 3); got != ev {
			t.Fatalf("event %q changed to %q", ev, got)
		}
	}
}

func decodeFrameError(t *testing.T, out string) map[string]any {
	t.Helper()
	trimmed := strings.TrimSpace(out)
	if !strings.HasPrefix(trimmed, "data:") {
		t.Fatalf("not a data frame: %q", out)
	}
	payload := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
	var body map[string]any
	if err := json.Unmarshal([]byte(payload), &body); err != nil {
		t.Fatalf("frame payload is not JSON (%v): %q", err, payload)
	}
	return body
}

func TestStreamErrorNormalizerStampsNumericStatus(t *testing.T) {
	cases := []struct {
		name       string
		frame      string
		wantStatus float64
	}{
		{
			name:       "object error without status",
			frame:      "data: {\"error\":{\"message\":\"Upstream request failed\",\"type\":\"server_error\"}}\n\n",
			wantStatus: 502,
		},
		{
			name:       "object error with non-numeric code",
			frame:      "data: {\"error\":{\"message\":\"x\",\"code\":\"stream_interrupted\"}}\n\n",
			wantStatus: 502,
		},
		{
			name:       "rate limit hint",
			frame:      "data: {\"error\":{\"message\":\"Rate limit exceeded\",\"type\":\"rate_limit_error\"}}\n\n",
			wantStatus: 429,
		},
		{
			name:       "timeout hint",
			frame:      "data: {\"error\":{\"message\":\"upstream timed out\"}}\n\n",
			wantStatus: 504,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, step := range []int{1, 7, 4096} {
				got := runStreamErrorNormalizer(t, tc.frame, step)
				body := decodeFrameError(t, got)
				errObj, ok := body["error"].(map[string]any)
				if !ok {
					t.Fatalf("step=%d: error is not an object: %s", step, got)
				}
				if errObj["status"] != tc.wantStatus {
					t.Fatalf("step=%d: error.status = %v, want %v (%s)", step, errObj["status"], tc.wantStatus, got)
				}
			}
		})
	}
}

func TestStreamErrorNormalizerPreservesMessageAndType(t *testing.T) {
	frame := "data: {\"error\":{\"message\":\"Upstream request failed\",\"type\":\"server_error\",\"code\":\"upstream_failed\",\"param\":null}}\n\n"
	got := runStreamErrorNormalizer(t, frame, 4096)
	body := decodeFrameError(t, got)
	errObj := body["error"].(map[string]any)
	if errObj["message"] != "Upstream request failed" || errObj["type"] != "server_error" || errObj["code"] != "upstream_failed" {
		t.Fatalf("fields lost: %s", got)
	}
	if v, ok := errObj["param"]; !ok || v != nil {
		t.Fatalf("param lost: %s", got)
	}
}

func TestStreamErrorNormalizerSkipsFramesWithNumericStatus(t *testing.T) {
	frames := []string{
		"data: {\"error\":{\"message\":\"x\",\"code\":429}}\n\n",
		"data: {\"error\":{\"message\":\"x\",\"code\":\"503\"}}\n\n",
		"data: {\"error\":{\"message\":\"x\",\"status\":500}}\n\n",
		"data: {\"error\":{\"message\":\"x\",\"status\":\"502\"}}\n\n",
		"data: {\"error\":{\"message\":\"x\"},\"code\":502}\n\n",
	}
	for _, frame := range frames {
		if got := runStreamErrorNormalizer(t, frame, 5); got != frame {
			t.Fatalf("frame with numeric status changed:\n got %q\nwant %q", got, frame)
		}
	}
}

func TestStreamErrorNormalizerStampsStringErrorAtTopLevel(t *testing.T) {
	frame := "data: {\"error\":\"Upstream request failed\"}\n\n"
	got := runStreamErrorNormalizer(t, frame, 2)
	body := decodeFrameError(t, got)
	if body["error"] != "Upstream request failed" {
		t.Fatalf("string error lost: %s", got)
	}
	if body["status"] != float64(502) {
		t.Fatalf("top-level status = %v, want 502: %s", body["status"], got)
	}
}

func TestStreamErrorNormalizerOnlyTouchesErrorFrame(t *testing.T) {
	clean := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n"
	bad := "data: {\"error\":{\"message\":\"Upstream request failed\"}}\n\n"
	done := "data: [DONE]\n\n"
	got := runStreamErrorNormalizer(t, clean+bad+done, 4)
	if !strings.HasPrefix(got, clean) {
		t.Fatalf("leading clean frame changed: %q", got)
	}
	if !strings.HasSuffix(got, done) {
		t.Fatalf("trailing [DONE] frame changed: %q", got)
	}
	middle := strings.TrimSuffix(strings.TrimPrefix(got, clean), done)
	body := decodeFrameError(t, middle)
	if body["error"].(map[string]any)["status"] != float64(502) {
		t.Fatalf("middle error frame not stamped: %q", middle)
	}
}

func TestStreamErrorNormalizerHandlesCRLF(t *testing.T) {
	frame := "data: {\"error\":{\"message\":\"Upstream request failed\"}}\r\n\r\n"
	got := runStreamErrorNormalizer(t, frame, 3)
	if !strings.HasSuffix(got, "\r\n\r\n") {
		t.Fatalf("CRLF separator lost: %q", got)
	}
	body := decodeFrameError(t, got)
	if body["error"].(map[string]any)["status"] != float64(502) {
		t.Fatalf("CRLF frame not stamped: %q", got)
	}
}

func TestStreamErrorNormalizerHandlesUnterminatedLastEvent(t *testing.T) {
	frame := "data: {\"error\":{\"message\":\"Upstream request failed\"}}"
	got := runStreamErrorNormalizer(t, frame, 1)
	body := decodeFrameError(t, strings.TrimSpace(got)+"\n\n")
	if body["error"].(map[string]any)["status"] != float64(502) {
		t.Fatalf("unterminated frame not stamped: %q", got)
	}
}
