package proxy

import (
	"context"
	"net/http"
	"testing"

	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
)

// A 200 SSE stream that opens with an error frame saying "No available channel
// for model X under group Y" is the new-api way of reporting a model-scoped
// outage. Before this fix the frame reached the failure bookkeeping with
// result.Err set and result.Body nil, so the model-scoped branch (which
// required result.Err == nil and read the text from the body) never ran: the
// whole member was cooled and the pair kept being retried on every request.
// It must cool only the hit (member, model) pair, like the same rejection
// delivered as a plain HTTP body.
func TestStreamErrorFrameModelScopedUnavailableCoolsOnlyThatModel(t *testing.T) {
	errFrame := "data: " + `{"error":{"message":"No available channel for model deepseek-v4.1-flash-1214 under group Rice (retry)","type":"new_api_error","code":"get_channel_failed"}}` + "\n\n"
	okStream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, errFrame),
		response(http.StatusOK, okStream),
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-stream-frame-model-scoped",
		Model:     "model",
		Body:      []byte(`{"model":"model","stream":true}`),
		Stream:    true,
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 2 {
		t.Fatalf("calls = %d, want 2 (failover to the other channel)", len(upstream.calls))
	}

	hit, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}
	if hit.CooldownUntil != nil {
		t.Fatalf("model-scoped failure must not cool the whole member, got cooldown %v", hit.CooldownUntil)
	}
	if !service.isModelCooling(highMember, "model") {
		t.Fatal("expected the hit (member, model) pair to be cooling")
	}
	low, err := db.RouteMember.GetByID(lowMember)
	if err != nil {
		t.Fatal(err)
	}
	if low.CooldownUntil != nil {
		t.Fatalf("low member should not be cooled, got %v", low.CooldownUntil)
	}
	if service.isModelCooling(lowMember, "model") {
		t.Fatal("low member should not be model-cooled")
	}
}

// The same frame must also be attributed in the attempt log: a plain 4xx body
// carrying "No available channel for model X" is classified model_not_found by
// classifyErrorBriefText, so the Logs page renders the not_found class (not
// the generic stream_error_frame shape) and TopFailBriefs groups the stream
// and non-stream deliveries of the outage together.
func TestStreamErrorFrameModelScopedLogsModelNotFoundBrief(t *testing.T) {
	errFrame := "data: " + `{"error":{"message":"No available channel for model deepseek-v4.1-flash-1214 under group Rice (retry)","type":"new_api_error","code":"get_channel_failed"}}` + "\n\n"
	okStream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, errFrame),
		response(http.StatusOK, okStream),
	}}
	service, db, _, _ := setupProxy(t, upstream)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-stream-frame-brief",
		Model:     "model",
		Body:      []byte(`{"model":"model","stream":true}`),
		Stream:    true,
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()

	logs, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Model: "model", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, log := range logs {
		if log.RequestID != "req-stream-frame-brief" {
			continue
		}
		for _, attempt := range log.Attempts {
			if attempt.ErrorBrief == "model_not_found" {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("expected a model_not_found brief for the model-scoped error frame, got %+v", logs)
	}
}

// A zh-TW new-api relay (production channel 24, "靴貓公益站") reports a
// model-scoped gap in Traditional Chinese:
//
//	這個模型的上游暫時無法使用（已試過其他渠道），請稍後再試或換一個模型
//
// Before isModelScopedUnavailable recognized the Traditional-Chinese wording,
// the same outage the simplified strings already handled fell through to the
// channel-wide branch: the whole member was cooled and the channel
// consecutive-failure counter was bumped (auto-disable risk) even though the
// channel is fine for its other models. It must cool only that (member, model)
// pair and log the model_not_found brief.
func TestStreamErrorFrameTraditionalChineseModelScopedCoolsOnlyThatModel(t *testing.T) {
	errFrame := "data: " + `{"error":{"message":"這個模型的上游暫時無法使用（已試過其他渠道），請稍後再試或換一個模型","type":"new_api_error","code":"bad_response_status_code"}}` + "\n\n"
	okStream := "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: [DONE]\n\n"
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusOK, errFrame),
		response(http.StatusOK, okStream),
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "req-stream-frame-zh-tw-model-scoped",
		Model:     "model",
		Body:      []byte(`{"model":"model","stream":true}`),
		Stream:    true,
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	defer result.Body.Close()
	if len(upstream.calls) != 2 {
		t.Fatalf("calls = %d, want 2 (failover to the other channel)", len(upstream.calls))
	}

	hit, err := db.RouteMember.GetByID(highMember)
	if err != nil {
		t.Fatal(err)
	}
	if hit.CooldownUntil != nil {
		t.Fatalf("model-scoped failure must not cool the whole member, got cooldown %v", hit.CooldownUntil)
	}
	if !service.isModelCooling(highMember, "model") {
		t.Fatal("expected the hit (member, model) pair to be cooling")
	}
	low, err := db.RouteMember.GetByID(lowMember)
	if err != nil {
		t.Fatal(err)
	}
	if low.CooldownUntil != nil {
		t.Fatalf("low member should not be cooled, got %v", low.CooldownUntil)
	}

	logs, err := db.ProxyLog.ListFilter(store.ProxyLogFilter{Model: "model", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, log := range logs {
		if log.RequestID != "req-stream-frame-zh-tw-model-scoped" {
			continue
		}
		for _, attempt := range log.Attempts {
			if attempt.ErrorBrief == "model_not_found" {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("expected a model_not_found brief for the Traditional-Chinese model-scoped error frame, got %+v", logs)
	}
}
