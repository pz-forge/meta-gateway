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
	if body != partial+string(streamInterruptedSSEFrame) {
		t.Fatalf("body = %q, want partial + error frame", body)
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
