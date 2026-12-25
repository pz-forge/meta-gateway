package httpapi

import (
	"context"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
)

// A cut-off pass-through stream must be terminated with an error frame in the
// client's own wire protocol. Previously every path got the OpenAI chat-shaped
// `data: {"error":...}` frame, which Anthropic SDKs ignore (they look for
// `event: error` + {"type":"error",...}) and Responses clients do not parse
// either (their error event is `event: error` with type/code/message).
func TestTruncatedSSEErrorFrameMatchesClientProtocol(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "alias", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name    string
		req     proxy.Request
		partial string
	}{
		{
			name:    "anthropic messages pass-through",
			req:     proxy.Request{RequestID: "trunc-anthropic", Model: "alias", OpenAIPath: "messages", DownstreamProtocol: "anthropic"},
			partial: "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_1\",\"role\":\"assistant\",\"content\":[]}}\n\nevent: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"text_delta\",\"text\":\"hi\"}}\n\n",
		},
		{
			name:    "responses pass-through",
			req:     proxy.Request{RequestID: "trunc-responses", Model: "alias", OpenAIPath: "responses"},
			partial: "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"hi\"}\n\n",
		},
		{
			name:    "openai chat unchanged",
			req:     proxy.Request{RequestID: "trunc-chat", Model: "alias", OpenAIPath: "chat/completions"},
			partial: "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n",
		},
	}

	handler := &RelayHandler{db: db}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := streamInterruptedFrame(tc.req, tc.req.RequestID)
			logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: tc.req.RequestID, ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
			if err != nil {
				t.Fatal(err)
			}
			rec := httptest.NewRecorder()
			handler.writeObservedUpstreamResult(rec, context.Background(),
				tc.req,
				&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
				&relay.Result{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.partial))}, true, nil, nil, nil)

			body := rec.Body.String()
			if body != tc.partial+string(want) {
				t.Fatalf("body = %q, want partial + %q", body, want)
			}
			if !strings.Contains(body, `request_id=\"`+tc.req.RequestID+`\"`) && !strings.Contains(body, "request_id="+tc.req.RequestID) {
				t.Fatalf("interruption frame lost the correlation id: %q", body)
			}
			if strings.Contains(body, string(streamInterruptedSSEFrame)) && !strings.Contains(string(want), string(streamInterruptedSSEFrame)) {
				t.Fatalf("OpenAI frame appended to non-OpenAI client: %q", body)
			}
			var outcome string
			if err := db.QueryRow(`SELECT outcome FROM route_request_outcomes WHERE request_id=?`, tc.req.RequestID).Scan(&outcome); err != nil {
				t.Fatal(err)
			}
			if outcome != "failed" {
				t.Fatalf("outcome = %s, want failed", outcome)
			}
		})
	}
}
