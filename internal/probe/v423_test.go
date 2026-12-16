package probe

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
)

type guardedRelay struct{}

func (guardedRelay) ChatCompletionsWithMeta(_ context.Context, req proxy.Request) (*relay.Result, *proxy.AttemptMeta) {
	if req.PreferChannelID == 1 {
		return &relay.Result{
			StatusCode: 400,
			LatencyMs:  5,
			Body:       io.NopCloser(strings.NewReader(`{"code":"anti_probe_blocked","message":"反测活已拦截本次请求：多次发送同类短测活请求"}`)),
		}, &proxy.AttemptMeta{ChannelID: 1}
	}
	return &relay.Result{
		StatusCode: 502,
		LatencyMs:  5,
		Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"bad gateway"}}`)),
	}, &proxy.AttemptMeta{ChannelID: 2}
}

func TestProbeAntiProbeBlockDoesNotMarkModelUnhealthy(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	service := NewService(db, guardedRelay{}, nil)
	task, err := service.Start(context.Background(), []Pair{
		{ChannelID: 1, Model: "blocked-model"},
		{ChannelID: 2, Model: "failed-model"},
	}, Options{MaxTokens: 16, Concurrency: 2})
	if err != nil {
		t.Fatal(err)
	}
	finished := waitForTask(t, db, task.ID)
	if finished.Status != store.ProbeTaskDone || finished.OKCount != 0 || finished.FailCount != 2 {
		t.Fatalf("task = %+v, want done with 0 ok / 2 failed", finished)
	}
	results, err := db.ListProbeResults(task.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(results) != 2 {
		t.Fatalf("probe results = %d, want 2 (both attempts recorded)", len(results))
	}

	health, err := db.ListModelHealth()
	if err != nil {
		t.Fatal(err)
	}
	if len(health) != 1 {
		t.Fatalf("model_health rows = %+v, want only the real failure", health)
	}
	if health[0].ChannelID != 2 || health[0].Model != "failed-model" || health[0].OK {
		t.Fatalf("unexpected model_health row: %+v", health[0])
	}
}
