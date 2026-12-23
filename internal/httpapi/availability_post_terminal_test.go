package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/usage"
)

// Production showed a handful of rows per week where a 200 SSE stream ended as
// completed_outcome='failed' with an empty error_brief: the stream had reached
// its terminal event (finish_reason/[DONE]) but the attempt carried a non-nil
// result.Err afterwards. The existing labelling only covered a missing terminal
// signal and an upstream error frame, so these rows stayed as "200 / failed"
// with no reason, were skipped by TopFailBriefs and never counted in channel
// diagnostics. Label them stream_delivery_error and keep the error text.
func TestObservedDeliveryLabelsPostTerminalStreamError(t *testing.T) {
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
	const sse = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n"
	logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "post-terminal", ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	res := &relay.Result{StatusCode: 200, Body: io.NopCloser(strings.NewReader(sse))}
	// Simulate any post-stream step (usage accounting, adapter teardown, ...)
	// that attaches an error to the result after the terminal chunk was written.
	onUsage := func(usage.Tokens, int, int, int64) {
		res.Err = errors.New("adapter failed after terminal")
	}
	handler.writeObservedUpstreamResult(httptest.NewRecorder(), ctx, proxy.Request{RequestID: "post-terminal", Model: "alias", OpenAIPath: "chat/completions"},
		&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
		res, true, onUsage, nil, nil)
	var outcome, brief, detail string
	if err := db.QueryRow(`SELECT completion_outcome, COALESCE(error_brief,''), COALESCE(error_detail,'') FROM proxy_logs WHERE request_id=?`, "post-terminal").Scan(&outcome, &brief, &detail); err != nil {
		t.Fatal(err)
	}
	if outcome != "failed" {
		t.Fatalf("outcome=%s want failed", outcome)
	}
	if brief != "stream_delivery_error" {
		t.Fatalf("brief=%q want stream_delivery_error", brief)
	}
	if !strings.Contains(detail, "adapter failed after terminal") {
		t.Fatalf("detail=%q should carry the post-terminal error", detail)
	}
}

// A completed stream with no trailing error must stay ok and unlabelled.
func TestObservedDeliveryCompletedStreamStaysClean(t *testing.T) {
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
	const sse = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n"
	logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "clean-stream", ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	handler.writeObservedUpstreamResult(httptest.NewRecorder(), ctx, proxy.Request{RequestID: "clean-stream", Model: "alias", OpenAIPath: "chat/completions"},
		&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
		&relay.Result{StatusCode: 200, Body: io.NopCloser(strings.NewReader(sse))}, true, nil, nil, nil)
	var outcome, brief, detail string
	if err := db.QueryRow(`SELECT completion_outcome, COALESCE(error_brief,''), COALESCE(error_detail,'') FROM proxy_logs WHERE request_id=?`, "clean-stream").Scan(&outcome, &brief, &detail); err != nil {
		t.Fatal(err)
	}
	if outcome != "ok" || brief != "" || detail != "" {
		t.Fatalf("outcome=%s brief=%q detail=%q", outcome, brief, detail)
	}
}
