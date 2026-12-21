package proxy

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

// An identical request-shaped 4xx text from three distinct channels means the
// request body itself is the problem: the exhausted walk must stop there and
// return the 4xx instead of walking the remaining channels with the same body.
func TestExhaustFailoverStopsOnIdenticalRequestShaped4xx(t *testing.T) {
	body := `{"error":{"message":"invalid_request: field messages is required"}}`
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusBadRequest, body),
		response(http.StatusBadRequest, body),
		response(http.StatusBadRequest, body),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highID, lowID := setupProxy(t, upstream)
	routeID, highChannel := exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	high, err := db.Channel.GetByID(highChannel)
	if err != nil {
		t.Fatal(err)
	}
	thirdID, err := db.Channel.Create(&domain.Channel{SiteID: high.SiteID, CredentialID: high.CredentialID, Name: "third", BaseURL: "https://third.example", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	exAddMember(t, db, routeID, thirdID, 20, "model-c")
	fourthID, err := db.Channel.Create(&domain.Channel{SiteID: high.SiteID, CredentialID: high.CredentialID, Name: "fourth", BaseURL: "https://fourth.example", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	exAddMember(t, db, routeID, fourthID, 10, "model-d")
	service.SetRetryPolicy(0, time.Minute)
	service.SetCrossChannelFailoverEnabled(true)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "shaped-consensus", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusBadRequest {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(upstream.calls) != 3 {
		t.Fatalf("calls = %d, want 3 (walk must stop once 3 channels agree): %#v", len(upstream.calls), upstream.calls)
	}
}

// Different 400 texts mean the channels disagree for channel-specific reasons
// (e.g. one rejects a parameter another accepts); the walk must keep going so
// a later channel can still answer 200.
func TestExhaustFailoverKeepsWalkingOnDivergent4xxTexts(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusBadRequest, `{"error":{"message":"unknown parameter: tools"}}`),
		response(http.StatusBadRequest, `{"error":{"message":"context length exceeded"}}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highID, lowID := setupProxy(t, upstream)
	routeID, highChannel := exConfigureMembers(t, db, highID, lowID, 50, 30, "model-a", "model-b")
	high, err := db.Channel.GetByID(highChannel)
	if err != nil {
		t.Fatal(err)
	}
	thirdID, err := db.Channel.Create(&domain.Channel{SiteID: high.SiteID, CredentialID: high.CredentialID, Name: "third", BaseURL: "https://third.example", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	exAddMember(t, db, routeID, thirdID, 20, "model-c")
	service.SetRetryPolicy(0, time.Minute)
	service.SetCrossChannelFailoverEnabled(true)
	service.SetExhaustChannelFailover(true, 0)

	result := service.ChatCompletions(context.Background(), Request{
		RequestID: "shaped-divergent", Model: "model", Body: []byte(`{"model":"model"}`),
	})
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(upstream.calls) != 3 {
		t.Fatalf("calls = %d, want 3: %#v", len(upstream.calls), upstream.calls)
	}
}
