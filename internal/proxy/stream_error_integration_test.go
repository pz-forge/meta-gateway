package proxy

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/relay"
)

// TestInStreamErrorFrameGetsNumericStatus replays the 2026-12-18 incident:
// upstream streams a few deltas and then a status-less error frame
// `data: {"error":{"message":"Upstream request failed","type":"server_error"}}`.
// The downstream frame must keep message/type and gain a numeric status so
// clients classify it as an upstream gateway error instead of "unknown".
func TestInStreamErrorFrameGetsNumericStatus(t *testing.T) {
	var sse strings.Builder
	sse.WriteString(dsmlChunk(t, map[string]any{"role": "assistant"}, nil))
	sse.WriteString(dsmlChunk(t, map[string]any{"reasoning_content": "thinking..."}, nil))
	sse.WriteString(dsmlChunk(t, map[string]any{"content": "partial answer"}, nil))
	sse.WriteString("data: {\"error\":{\"message\":\"Upstream request failed\",\"type\":\"server_error\"}}\n\n")
	upstreamBody := sse.String()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		for _, part := range strings.SplitAfter(upstreamBody, "\n\n") {
			_, _ = io.WriteString(w, part)
			w.(http.Flusher).Flush()
		}
	}))
	t.Cleanup(server.Close)

	service, db, high, _ := setupProxy(t, relay.NewWithClient(server.Client()))
	service.SetAdapterRegistry(adapters.NewRegistry(nil))
	pointChannelAt(t, db, channelOfMember(t, db, high), server.URL+"/v1")

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "in-stream-error", Model: "model",
		Body:   []byte(`{"model":"model","messages":[{"role":"user","content":"go"}],"stream":true}`),
		Stream: true, PreferMemberID: high,
	})
	if result.Body == nil {
		t.Fatalf("no body: status=%d err=%v", result.StatusCode, result.Err)
	}
	defer result.Body.Close()
	out, err := io.ReadAll(result.Body)
	if err != nil {
		t.Fatal(err)
	}

	var content strings.Builder
	var errFrame map[string]any
	for _, line := range strings.Split(string(out), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(line[len("data:"):])
		if payload == "[DONE]" {
			continue
		}
		var frame struct {
			Choices []struct {
				Delta struct {
					Content          string `json:"content"`
					ReasoningContent string `json:"reasoning_content"`
				} `json:"delta"`
			} `json:"choices"`
			Error map[string]any `json:"error"`
		}
		if err := json.Unmarshal([]byte(payload), &frame); err != nil {
			t.Fatalf("bad downstream frame %q: %v", payload, err)
		}
		if frame.Error != nil {
			errFrame = frame.Error
		}
		for _, c := range frame.Choices {
			content.WriteString(c.Delta.ReasoningContent)
			content.WriteString(c.Delta.Content)
		}
	}
	if content.String() != "thinking...partial answer" {
		t.Fatalf("deltas changed: %q", content.String())
	}
	if errFrame == nil {
		t.Fatalf("error frame missing downstream:\n%s", out)
	}
	if errFrame["message"] != "Upstream request failed" || errFrame["type"] != "server_error" {
		t.Fatalf("error fields lost: %v", errFrame)
	}
	if errFrame["status"] != float64(502) {
		t.Fatalf("error.status = %v, want 502", errFrame["status"])
	}
}
