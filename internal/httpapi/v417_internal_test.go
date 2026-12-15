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

// A client that disconnects before response headers arrive used to be logged
// as status 502 + "cancelled", indistinguishable from an upstream fault. The
// final delivery outcome rewrites it to 499 + client_canceled while mid-stream
// cancels keep their 200.
func TestObservedDeliveryRewritesPreHeaderCancelTo499(t *testing.T) {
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
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	logID, err := db.ProxyLog.Insert(&domain.ProxyLog{
		RequestID: "cancel-pre-header", ChannelID: 8, MemberID: 9, RouteID: routeID,
		Model: "alias", UpstreamModel: "real", Status: 502, ErrorBrief: "cancelled",
		CompletionOutcome: "failed",
	})
	if err != nil {
		t.Fatal(err)
	}
	handler.writeObservedUpstreamResult(httptest.NewRecorder(), ctx,
		proxy.Request{RequestID: "cancel-pre-header", Model: "alias", OpenAIPath: "chat/completions"},
		&proxy.AttemptMeta{RouteID: routeID, MemberID: 9, ChannelID: 8, UpstreamModel: "real", AttemptLogID: logID, RouteGroup: "default"},
		&relay.Result{StatusCode: 502, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"cancelled"}}`))},
		false, nil, nil, nil)

	var status int
	var brief, outcome string
	if err := db.QueryRow(`SELECT status, error_brief, completion_outcome FROM proxy_logs WHERE id = ?`, logID).
		Scan(&status, &brief, &outcome); err != nil {
		t.Fatal(err)
	}
	if outcome != "canceled" {
		t.Fatalf("outcome = %s, want canceled", outcome)
	}
	if status != 499 || brief != "client_canceled" {
		t.Fatalf("status=%d brief=%q, want 499 / client_canceled", status, brief)
	}
}
