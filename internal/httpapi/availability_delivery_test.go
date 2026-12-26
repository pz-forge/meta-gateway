package httpapi

import (
	"context"
	"errors"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/usage"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
)

type brokenObservationBody struct{}

func (brokenObservationBody) Read([]byte) (int, error) { return 0, errors.New("upstream stream broke") }
func (brokenObservationBody) Close() error             { return nil }

func TestObservedDeliveryDistinguishesCompleteBrokenAndCanceled(t *testing.T) {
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
	for _, tc := range []struct {
		name, want string
		body       io.ReadCloser
		canceled   bool
	}{
		{"complete", "ok", io.NopCloser(strings.NewReader(`{"choices":[]}`)), false},
		{"broken", "failed", brokenObservationBody{}, false},
		{"canceled", "canceled", io.NopCloser(strings.NewReader(`{"choices":[]}`)), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: tc.name, ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200})
			if err != nil {
				t.Fatal(err)
			}
			handler.writeObservedUpstreamResult(httptest.NewRecorder(), ctx, proxy.Request{RequestID: tc.name, Model: "alias", OpenAIPath: "chat/completions"},
				&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"}, &relay.Result{StatusCode: 200, Body: tc.body}, false, nil, nil, nil)
			var outcome, logOutcome string
			if err := db.QueryRow(`SELECT outcome FROM route_request_outcomes WHERE request_id=?`, tc.name).Scan(&outcome); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRow(`SELECT completion_outcome FROM proxy_logs WHERE request_id=?`, tc.name).Scan(&logOutcome); err != nil {
				t.Fatal(err)
			}
			if outcome != tc.want || logOutcome != tc.want {
				t.Fatalf("outcome=%s log=%s want %s", outcome, logOutcome, tc.want)
			}
		})
	}
}

// After the model emits its terminal SSE event, clients routinely close the
// socket while the proxy is still flushing the last chunk/usage frame. That
// disconnect used to be recorded as "canceled" even though the answer was
// complete; sniffing the terminal signal fixes the outcome.
func TestObservedDeliveryCountsTerminalSSEAsOKDespiteCancel(t *testing.T) {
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
	for _, tc := range []struct {
		name, want, sse string
	}{
		{"sse-finish-reason", "ok", "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n"},
		{"sse-done", "ok", "data: [DONE]\n\n"},
		{"sse-anthropic-stop", "ok", "event: message_delta\ndata: {\"delta\":{\"stop_reason\":\"end_turn\"}}\n\n"},
		{"sse-responses", "ok", "event: response.completed\ndata: {\"type\":\"response.completed\"}\n\n"},
		{"sse-partial", "canceled", "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n"},
		{"sse-anthropic-error", "failed", "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n"},
		{"sse-openai-error-frame", "failed", "data: {\"error\":{\"message\":\"boom\",\"type\":\"server_error\"}}\n\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: tc.name, ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
			if err != nil {
				t.Fatal(err)
			}
			handler.writeObservedUpstreamResult(httptest.NewRecorder(), ctx, proxy.Request{RequestID: tc.name, Model: "alias", OpenAIPath: "chat/completions"},
				&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
				&relay.Result{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.sse))}, true, nil, nil, nil)
			var outcome, logOutcome string
			if err := db.QueryRow(`SELECT outcome FROM route_request_outcomes WHERE request_id=?`, tc.name).Scan(&outcome); err != nil {
				t.Fatal(err)
			}
			if err := db.QueryRow(`SELECT completion_outcome, total_ms FROM proxy_logs WHERE request_id=?`, tc.name).Scan(&logOutcome, new(int64)); err != nil {
				t.Fatal(err)
			}
			if outcome != tc.want || logOutcome != tc.want {
				t.Fatalf("outcome=%s log=%s want %s", outcome, logOutcome, tc.want)
			}
		})
	}
}

// A 2xx stream that breaks after the client already received text was recorded
// as failed with an empty error_brief: the logs page showed "200 / failed" with
// no reason, TopFailBriefs skipped the row (status < 400 and empty brief) and
// the channel diagnostics never counted it as a stream interruption. Label the
// two post-first-byte failures without touching complete or client-canceled
// streams.
func TestObservedDeliveryLabelsPostFirstByteStreamFailures(t *testing.T) {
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
	for _, tc := range []struct {
		name, sse, wantOutcome, wantBrief string
		canceled                          bool
		bodyErr                           error
		mustDetail, notDetail             string
	}{
		{"truncated", "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n", "failed", "stream_interrupted", false, nil, "", ""},
		{"error-frame", "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\ndata: {\"error\":{\"message\":\"boom\",\"type\":\"server_error\"}}\n\n", "failed", "stream_error_frame", false, nil, "", ""},
		{"client-cancel", "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n", "canceled", "", true, nil, "", ""},
		{"completed", "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n", "ok", "", false, nil, "", ""},
		{
			// A reset upstream connection is the difference between "the channel is
			// flaky" and "the client walked away". error_detail has to carry that,
			// and it must never copy an API key out of the error text.
			"reset-with-key",
			"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n",
			"failed", "stream_interrupted", false,
			errors.New("read tcp 10.1.2.3:443->10.9.9.9:51000: connection reset by peer (upstream key=sk-abcdefghijklmnopqrstuvwxyz)"),
			"connection reset by peer", "sk-abcdefghijklmnopqrstuvwxyz",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: tc.name, ChannelID: 8, MemberID: 9, RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
			if err != nil {
				t.Fatal(err)
			}
			rec := httptest.NewRecorder()
			var body io.Reader = strings.NewReader(tc.sse)
			if tc.bodyErr != nil {
				body = &readerThenError{r: body, err: tc.bodyErr}
			}
			handler.writeObservedUpstreamResult(rec, ctx, proxy.Request{RequestID: tc.name, Model: "alias", OpenAIPath: "chat/completions"},
				&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
				&relay.Result{StatusCode: 200, Body: io.NopCloser(body)}, true, nil, nil, nil)
			var outcome, brief, detail string
			if err := db.QueryRow(`SELECT completion_outcome, COALESCE(error_brief,''), COALESCE(error_detail,'') FROM proxy_logs WHERE request_id=?`, tc.name).Scan(&outcome, &brief, &detail); err != nil {
				t.Fatal(err)
			}
			if outcome != tc.wantOutcome || brief != tc.wantBrief {
				t.Fatalf("outcome=%s brief=%q, want %s/%q", outcome, brief, tc.wantOutcome, tc.wantBrief)
			}
			// The expanded log row shows error_detail, so the two labelled failures
			// must carry an explanation while ok/canceled rows stay clean.
			if tc.wantBrief != "" && detail == "" {
				t.Fatalf("brief %q should come with an error_detail, got empty", brief)
			}
			if tc.wantBrief == "" && detail != "" {
				t.Fatalf("outcome %s should not set error_detail, got %q", outcome, detail)
			}
			if tc.wantBrief == "stream_interrupted" && !strings.Contains(rec.Body.String(), "stream_interrupted") {
				t.Fatalf("client should be told the stream was interrupted, body=%q", rec.Body.String())
			}
			if tc.mustDetail != "" && !strings.Contains(detail, tc.mustDetail) {
				t.Fatalf("error_detail %q must mention %q", detail, tc.mustDetail)
			}
			if tc.notDetail != "" && strings.Contains(detail, tc.notDetail) {
				t.Fatalf("error_detail leaked a credential: %q", detail)
			}
		})
	}
}

func TestSSETerminalSignal(t *testing.T) {
	for _, tc := range []struct {
		name string
		buf  string
		want bool
	}{
		{"done", "data: [DONE]\n\n", true},
		{"finish", `{"choices":[{"finish_reason":"stop"}]}`, true},
		{"null finish", `{"choices":[{"finish_reason":null}]}`, false},
		{"escaped text", `{"delta":{"content":"\"finish_reason\":\"stop\""}}`, false},
		{"anthropic", `"stop_reason":"end_turn"`, true},
		{"message_stop", "event: message_stop", true},
		{"response completed", "event: response.completed", true},
		{"message_stop json", `data: {"type":"message_stop"}`, true},
		{"response completed spaced json", `data: {"type": "response.completed"}`, true},
		{"done without space", "data:[DONE]\n\n", true},
		{"content mentions done", `data: {"choices":[{"delta":{"content":"the SSE sentinel [DONE] ends the stream"}}]}`, false},
		{"content mentions message_stop", `data: {"choices":[{"delta":{"content":"emit event: message_stop at the end"}}]}`, false},
		{"content mentions response.completed", `data: {"choices":[{"delta":{"content":"see response.completed in the docs"}}]}`, false},
		{"data line is not done", `data: {"choices":[{"delta":{"content":"[DONE]"}}]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sseTerminalSignal([]byte(tc.buf)); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

func TestSSEFailureSignal(t *testing.T) {
	for _, tc := range []struct {
		name string
		buf  string
		want bool
	}{
		{"responses failed", "event: response.failed\ndata: {\"type\":\"response.failed\"}", true},
		{"responses failed event only", "event: response.failed\n\n", true},
		{"responses failed no space", "event:response.failed\ndata: {}\n\n", true},
		{"responses failed spaced json", `data: {"type": "response.failed"}`, true},
		{"anthropic error", "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\"}}", true},
		{"anthropic error spaced", `data: {"type": "error", "error": {"type": "overloaded_error"}}`, true},
		{"openai error frame", `data: {"error":{"message":"boom"}}`, true},
		{"openai error spaced", `data: {"error": {"message":"boom"}}`, true},
		{"escaped content", `{"delta":{"content":"{\"error\":{\"message\":\"x\"}}"}}`, false},
		{"content mentions response.failed", `data: {"choices":[{"delta":{"content":"the response.failed event carries the error"}}]}`, false},
		{"content mentions type error quoted", `data: {"choices":[{"delta":{"content":"write \"type\":\"error\" in the frame"}}]}`, false},
		{"null error", `{"response":{"error":null}}`, false},
		{"normal chunk", `data: {"choices":[{"delta":{"content":"hi"}}]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sseFailureSignal([]byte(tc.buf)); got != tc.want {
				t.Fatalf("got %v want %v", got, tc.want)
			}
		})
	}
}

// A terminal marker split across two Write calls must still be recognised.
func TestObservedWriterSniffsSplitMarker(t *testing.T) {
	rec := httptest.NewRecorder()
	w := &observedWriter{ResponseWriter: rec, sniffSSE: true}
	chunks := []string{`data: {"choices":[{"delta":{},"finish_`, `reason":"stop"}]}`, "\n\n"}
	for _, chunk := range chunks {
		if _, err := w.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	if !w.sawTerminal.Load() {
		t.Fatal("expected split finish_reason to be detected")
	}
}

// Model output can legitimately mention SSE markers ("response.failed",
// "[DONE]", "message_stop") when the user asks about streaming APIs. Those
// words inside a JSON content string must not be mistaken for protocol
// events: previously a content substring "response.failed" set sawFailure
// and a normal, completed answer was recorded as a failed request.
func TestObservedWriterIgnoresMarkersInContent(t *testing.T) {
	rec := httptest.NewRecorder()
	w := &observedWriter{ResponseWriter: rec, sniffSSE: true}
	chunks := []string{
		`data: {"choices":[{"delta":{"content":"the response.failed event accompanies [DONE] and message_stop"}}]}` + "\n\n",
		`data: {"choices":[{"delta":{},"finish_reason":"stop"}]}` + "\n\n",
		"data: [DONE]\n\n",
	}
	for _, chunk := range chunks {
		if _, err := w.Write([]byte(chunk)); err != nil {
			t.Fatal(err)
		}
	}
	if w.sawFailure.Load() {
		t.Fatal("content text must not be treated as a protocol failure event")
	}
	if !w.sawTerminal.Load() {
		t.Fatal("expected terminal signal from finish_reason/[DONE]")
	}
}

// A stream's forward call only returns after the first upstream byte is
// peeked, so the header wait (latency_ms) is shorter than first_byte_ms.
// total_ms used to be built from latency_ms, which dropped the gap between
// headers and the first byte and could store a total *below* first_byte_ms;
// tokens_per_second then divided by that nonsense window. Both must now be
// anchored on the first byte.
func TestObservedDeliveryTotalMsAnchoredOnFirstByte(t *testing.T) {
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
	const (
		headerMs = 400 // latency_ms: forward returned after headers
		firstMs  = 900 // upstream headers + first-byte peek
	)
	logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "req-timing", ChannelID: 8, MemberID: 9,
		RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true, LatencyMs: headerMs})
	if err != nil {
		t.Fatal(err)
	}
	// A real body is written to the client, so the response writer needs a real
	// flushing ResponseWriter rather than the buffering test one.
	rec := httptest.NewRecorder()
	sse := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"
	body := strings.NewReader(strings.Repeat(sse, 200))
	handler.writeObservedUpstreamResult(rec, context.Background(),
		proxy.Request{RequestID: "req-timing", Model: "alias", OpenAIPath: "chat/completions"},
		&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
		&relay.Result{StatusCode: 200, LatencyMs: headerMs, FirstByteMs: firstMs, Body: io.NopCloser(body)},
		true, func(u usage.Tokens, _ int, _ int, _ int64) {
			// Mirrors the live order: the usage backfill runs first, then the
			// first-byte time is attached.
			if _, err := db.Exec(`UPDATE proxy_logs SET completion_tokens = ?, first_byte_ms = ? WHERE id = ?`, 125, firstMs, logID); err != nil {
				t.Fatal(err)
			}
		}, nil, nil)

	var totalMs, firstByte, completion int
	var tps float64
	if err := db.QueryRow(`SELECT COALESCE(total_ms,0), COALESCE(first_byte_ms,0), completion_tokens, tokens_per_second FROM proxy_logs WHERE id=?`, logID).
		Scan(&totalMs, &firstByte, &completion, &tps); err != nil {
		t.Fatal(err)
	}
	if firstByte != firstMs {
		t.Fatalf("first_byte_ms=%d want %d", firstByte, firstMs)
	}
	if totalMs < firstMs {
		t.Fatalf("total_ms=%d dropped below first_byte_ms=%d", totalMs, firstMs)
	}
	// The test delivers the body in microseconds, so the first byte lands past
	// the halfway point and the effective window is the whole total (end-to-end
	// throughput) rather than the few-ms peek-to-end gap.
	windowMs := totalMs - firstByte
	if windowMs <= 0 || windowMs*2 < totalMs {
		windowMs = totalMs
	}
	genSeconds := float64(windowMs) / 1000.0
	if genSeconds < 0.01 {
		genSeconds = 0.01
	}
	want := float64(completion) / genSeconds
	if diff := tps - want; diff > 0.001 || diff < -0.001 {
		t.Fatalf("tps=%.3f want %.3f (total=%d first=%d tokens=%d)", tps, want, totalMs, firstByte, completion)
	}
}

// The generation-window TPS is only meaningful for a response that generated to
// completion. A stream the client aborted right after the first byte leaves a
// generation window of a few milliseconds, and dividing the tokens already
// received by that window reports absurd throughput (a canceled request looked
// like the fastest model on the box, and a "broken"/canceled stream is not a
// throughput sample at all). Those rows must keep TPS at 0.
func TestObservedDeliveryNoTPSForCanceledStream(t *testing.T) {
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
	logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "req-abort", ChannelID: 8, MemberID: 9,
		RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true, LatencyMs: 300})
	if err != nil {
		t.Fatal(err)
	}
	// Context already canceled: delivery stops immediately after the peek, so the
	// generation window collapses to near zero while tokens are still recorded.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	handler.writeObservedUpstreamResult(httptest.NewRecorder(), ctx,
		proxy.Request{RequestID: "req-abort", Model: "alias", OpenAIPath: "chat/completions"},
		&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
		&relay.Result{StatusCode: 200, LatencyMs: 300, FirstByteMs: 9_900, Body: io.NopCloser(strings.NewReader("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n"))},
		true, func(u usage.Tokens, _ int, _ int, _ int64) {
			if _, err := db.Exec(`UPDATE proxy_logs SET completion_tokens = 3000, first_byte_ms = 9900 WHERE id = ?`, logID); err != nil {
				t.Fatal(err)
			}
		}, nil, nil)

	var outcome string
	var tps float64
	var totalMs, firstByte int
	if err := db.QueryRow(`SELECT completion_outcome, tokens_per_second, COALESCE(total_ms,0), COALESCE(first_byte_ms,0) FROM proxy_logs WHERE id=?`, logID).
		Scan(&outcome, &tps, &totalMs, &firstByte); err != nil {
		t.Fatal(err)
	}
	if outcome == "complete" {
		t.Fatalf("canceled delivery recorded outcome=%s", outcome)
	}
	if tps != 0 {
		t.Fatalf("tps=%.1f for outcome=%s, want 0 (total=%d first=%d)", tps, outcome, totalMs, firstByte)
	}
}

// The dashboard usage summary and series read usage_records, which only had
// the HTTP status. A 200 stream that broke mid-delivery was therefore counted
// as a success there while the logs page showed it failed. The final outcome
// is mirrored onto the metered row so both views agree.
func TestObservedDeliveryMirrorsFailedOutcomeOntoUsageRecord(t *testing.T) {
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
	for _, tc := range []struct {
		name, sse, want string
	}{
		{"usage-broken", "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\n", "failed"},
		{"usage-complete", "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.Usage.Insert(&domain.UsageRecord{
				RequestID: tc.name, ChannelID: 8, Model: "alias", Path: "chat/completions",
				TotalTokens: 12, Status: 200,
			}); err != nil {
				t.Fatal(err)
			}
			logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: tc.name, ChannelID: 8, MemberID: 9,
				RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200, Stream: true})
			if err != nil {
				t.Fatal(err)
			}
			handler.writeObservedUpstreamResult(httptest.NewRecorder(), context.Background(),
				proxy.Request{RequestID: tc.name, Model: "alias", OpenAIPath: "chat/completions"},
				&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
				&relay.Result{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.sse))}, true, nil, nil, nil)
			var got string
			if err := db.QueryRow(`SELECT completion_outcome FROM usage_records WHERE request_id=?`, tc.name).Scan(&got); err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Fatalf("usage completion_outcome = %q, want %q", got, tc.want)
			}
		})
	}
}

// total_ms is the full client-visible duration, so a request that failed over
// through a 125s 524 before this attempt answered must report the wait, not
// just this attempt's own 2s latency. Production rows showed a 207s wait as
// 27s, hiding the whole failover penalty from p95/total-duration charts.
func TestObservedDeliveryTotalMsIncludesFailoverWait(t *testing.T) {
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
	for _, tc := range []struct {
		name        string
		priorMs     int
		wantAtLeast int64
	}{
		{"failover", 125000, 127000},
		{"direct", 0, 2000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: tc.name, ChannelID: 8, MemberID: 9,
				RouteID: routeID, Model: "alias", UpstreamModel: "real", Status: 200})
			if err != nil {
				t.Fatal(err)
			}
			handler.writeObservedUpstreamResult(httptest.NewRecorder(), context.Background(),
				proxy.Request{RequestID: tc.name, Model: "alias", OpenAIPath: "chat/completions"},
				&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real",
					AttemptLogID: logID, RouteGroup: "default", PriorElapsedMs: tc.priorMs},
				&relay.Result{StatusCode: 200, LatencyMs: 2000, Body: io.NopCloser(strings.NewReader(`{"choices":[]}`))},
				false, nil, nil, nil)
			var totalMs int64
			if err := db.QueryRow(`SELECT total_ms FROM proxy_logs WHERE id=?`, logID).Scan(&totalMs); err != nil {
				t.Fatal(err)
			}
			if totalMs < tc.wantAtLeast {
				t.Fatalf("total_ms = %d, want >= %d (prior=%d + latency=2000)", totalMs, tc.wantAtLeast, tc.priorMs)
			}
			if tc.priorMs == 0 && totalMs > 60000 {
				t.Fatalf("direct request total_ms = %d, want no failover wait added", totalMs)
			}
		})
	}
}

// readerThenError makes a clean EOF look like a reset connection: the bytes are
// delivered first, then the read fails, which is exactly the mid-body break that
// used to leave the attempt row without any cause.
type readerThenError struct {
	r   io.Reader
	err error
}

func (s *readerThenError) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	if err == io.EOF {
		return n, s.err
	}
	return n, err
}
