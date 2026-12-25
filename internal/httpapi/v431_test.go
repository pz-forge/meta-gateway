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

// A streamed answer that ends cleanly but without a protocol terminal marker
// (finish_reason / [DONE] / stop_reason / response.completed) used to count
// as ok and close silently: an OpenAI-compatible SDK would treat the partial
// text as a finished answer. It is now recorded as failed and the client gets
// an in-stream error frame so SDKs raise.
func TestTruncatedSSEWithoutTerminalIsFailedWithErrorFrame(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "alias", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	handler := &RelayHandler{db: db}

	partial := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n"
	const reqID = "truncated"
	logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: reqID, ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	handler.writeObservedUpstreamResult(rec, context.Background(),
		proxy.Request{RequestID: reqID, Model: "alias", OpenAIPath: "chat/completions"},
		&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
		&relay.Result{StatusCode: 200, Body: io.NopCloser(strings.NewReader(partial))}, true, nil, nil, nil)

	body := rec.Body.String()
	req := proxy.Request{RequestID: reqID, Model: "alias", OpenAIPath: "chat/completions"}
	if body != partial+string(streamInterruptedFrame(req, reqID)) {
		t.Fatalf("body = %q, want partial + error frame", body)
	}
	hint := " (request_id=" + reqID + ")"
	if !strings.Contains(body, hint) {
		t.Fatalf("stream error frame missing correlation hint %q: %q", hint, body)
	}
	if !strings.Contains(body, `"code":"stream_interrupted"`) {
		t.Fatalf("stream error frame missing: %q", body)
	}
	if !strings.Contains(body, `"status":502`) {
		t.Fatalf("stream error frame missing numeric status: %q", body)
	}

	var outcome, logOutcome string
	if err := db.QueryRow(`SELECT outcome FROM route_request_outcomes WHERE request_id=?`, reqID).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT completion_outcome FROM proxy_logs WHERE request_id=?`, reqID).Scan(&logOutcome); err != nil {
		t.Fatal(err)
	}
	if outcome != "failed" || logOutcome != "failed" {
		t.Fatalf("outcome=%s log=%s, want failed/failed", outcome, logOutcome)
	}
}

// A stream that does carry its terminal signal stays ok and gets no frame.
func TestCompletedSSEHasNoErrorFrame(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "alias", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	handler := &RelayHandler{db: db}

	complete := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	const reqID = "complete"
	logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: reqID, ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	handler.writeObservedUpstreamResult(rec, context.Background(),
		proxy.Request{RequestID: reqID, Model: "alias", OpenAIPath: "chat/completions"},
		&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
		&relay.Result{StatusCode: 200, Body: io.NopCloser(strings.NewReader(complete))}, true, nil, nil, nil)

	if got := rec.Body.String(); got != complete {
		t.Fatalf("completed stream body changed: %q", got)
	}
	var outcome string
	if err := db.QueryRow(`SELECT outcome FROM route_request_outcomes WHERE request_id=?`, reqID).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if outcome != "ok" {
		t.Fatalf("outcome = %s, want ok", outcome)
	}
}

// A client cancel mid-stream must not append a frame to a connection nobody
// is reading anymore (and stays recorded as canceled).
func TestCanceledTruncatedSSEHasNoErrorFrame(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "alias", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	handler := &RelayHandler{db: db}

	partial := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n"
	const reqID = "canceled-partial"
	logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: reqID, ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	rec := httptest.NewRecorder()
	handler.writeObservedUpstreamResult(rec, ctx,
		proxy.Request{RequestID: reqID, Model: "alias", OpenAIPath: "chat/completions"},
		&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
		&relay.Result{StatusCode: 200, Body: io.NopCloser(strings.NewReader(partial))}, true, nil, nil, nil)

	if got := rec.Body.String(); got != partial {
		t.Fatalf("canceled stream body = %q, want unchanged partial", got)
	}
	var outcome string
	if err := db.QueryRow(`SELECT outcome FROM route_request_outcomes WHERE request_id=?`, reqID).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if outcome != "canceled" {
		t.Fatalf("outcome = %s, want canceled", outcome)
	}
}

// A duplicate-reasoning stream is truncated on purpose by the proxy guard so
// the client retries (aionrs treats a missing terminator as a retryable
// connection error). The delivery layer must not append the generic
// stream_interrupted frame (its 502 would stop the retry) and must record the
// attempt as failed with a diagnostic error_brief.
func TestDuplicateReasoningStreamSkipsInterruptedFrameAndMarksFailed(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "alias", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	handler := &RelayHandler{db: db}

	partial := "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"plan\"},\"finish_reason\":null}]}\n\n" +
		": meta-gateway: duplicate reasoning content without tool calls; stream truncated for retry\n\n"
	const reqID = "duplicate-reasoning"
	logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: reqID, ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	handler.writeObservedUpstreamResult(rec, context.Background(),
		proxy.Request{RequestID: reqID, Model: "alias", OpenAIPath: "chat/completions"},
		&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
		&relay.Result{StatusCode: 200, StreamAnomaly: true, Body: io.NopCloser(strings.NewReader(partial))}, true, nil, nil, nil)

	if got := rec.Body.String(); got != partial {
		t.Fatalf("duplicate-reasoning stream body = %q, want unchanged partial (no error frame)", got)
	}
	if strings.Contains(rec.Body.String(), "stream_interrupted") {
		t.Fatalf("generic stream_interrupted frame must be suppressed: %q", rec.Body.String())
	}
	var outcome, logOutcome, brief string
	if err := db.QueryRow(`SELECT outcome FROM route_request_outcomes WHERE request_id=?`, reqID).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT completion_outcome, COALESCE(error_brief,'') FROM proxy_logs WHERE request_id=?`, reqID).Scan(&logOutcome, &brief); err != nil {
		t.Fatal(err)
	}
	if outcome != "failed" || logOutcome != "failed" {
		t.Fatalf("outcome=%s log=%s, want failed/failed", outcome, logOutcome)
	}
	if brief != "duplicate_reasoning_content" {
		t.Fatalf("error_brief = %q, want duplicate_reasoning_content", brief)
	}
}

// Responses API streams end with response.failed when the upstream chat
// stream died before finish_reason/[DONE]. That event is terminal for the
// Responses client (no generic chat-style stream_interrupted frame may be
// appended after it) and must be recorded as a failed attempt, never ok.
func TestResponsesFailedEventSkipsInterruptedFrameAndMarksFailed(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "alias", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	handler := &RelayHandler{db: db}

	body := "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"status\":\"in_progress\"}}\n\n" +
		"event: response.failed\ndata: {\"type\":\"response.failed\",\"response\":{\"id\":\"resp_1\",\"status\":\"failed\",\"error\":{\"code\":\"stream_disconnected\",\"message\":\"upstream stream ended before completion\"}}}\n\n"
	const reqID = "responses-failed"
	logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: reqID, ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	handler.writeObservedUpstreamResult(rec, context.Background(),
		proxy.Request{RequestID: reqID, Model: "alias", OpenAIPath: "responses"},
		&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
		&relay.Result{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, true, nil, nil, nil)

	if got := rec.Body.String(); got != body {
		t.Fatalf("response.failed stream body = %q, want unchanged (no stream_interrupted appended)", got)
	}
	var outcome, logOutcome string
	if err := db.QueryRow(`SELECT outcome FROM route_request_outcomes WHERE request_id=?`, reqID).Scan(&outcome); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT completion_outcome FROM proxy_logs WHERE request_id=?`, reqID).Scan(&logOutcome); err != nil {
		t.Fatal(err)
	}
	if outcome != "failed" || logOutcome != "failed" {
		t.Fatalf("outcome=%s log=%s, want failed/failed", outcome, logOutcome)
	}
}
