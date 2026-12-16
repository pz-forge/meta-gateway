package discovery_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestRefreshIgnoresEmptyModelSnapshot(t *testing.T) {
	var empty atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if empty.Load() {
			_, _ = io.WriteString(w, `{"data":[]}`)
			return
		}
		_, _ = io.WriteString(w, `{"data":[{"id":"model-a"},{"id":"model-b"}]}`)
	}))
	defer upstream.Close()
	db, service, channelID := setupService(t, upstream.URL, "openai-compatible")

	if _, err := service.Refresh(t.Context(), channelID); err != nil {
		t.Fatal(err)
	}
	channel, err := db.Channel.GetByID(channelID)
	if err != nil {
		t.Fatal(err)
	}
	if channel.ModelsCSV != "model-a,model-b" {
		t.Fatalf("initial reconcile models=%q", channel.ModelsCSV)
	}

	empty.Store(true)
	result, err := service.Refresh(t.Context(), channelID)
	if err != nil {
		t.Fatal(err)
	}
	if !result.SkippedEmpty {
		t.Fatalf("empty snapshot not reported as skipped: %+v", result)
	}
	if len(result.Models) != 2 {
		t.Fatalf("result models=%v, want kept model-a/model-b", result.Models)
	}
	channel, err = db.Channel.GetByID(channelID)
	if err != nil {
		t.Fatal(err)
	}
	if channel.ModelsCSV != "model-a,model-b" {
		t.Fatalf("empty snapshot wiped models_csv: %q", channel.ModelsCSV)
	}
	models, err := db.DiscoveredModel.List(&channelID)
	if err != nil || len(models) != 2 {
		t.Fatalf("discovered models after empty snapshot = %d err=%v, want 2", len(models), err)
	}
	changes, err := db.ModelChanges()
	if err != nil {
		t.Fatal(err)
	}
	if len(changes.Items) != 0 {
		t.Fatalf("empty snapshot recorded model changes: %+v", changes.Items)
	}

	summary, err := service.RefreshAll(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if summary.SuccessCount != 0 || summary.FailureCount != 1 {
		t.Fatalf("refresh-all summary=%+v, want 1 failure", summary)
	}
	if len(summary.Items) != 1 || summary.Items[0].Error != "empty_snapshot_ignored" {
		t.Fatalf("refresh-all item=%+v", summary.Items)
	}
	// The API-level refresh result must carry the same flag for the console.
	if summary.Items[0].Result == nil || !summary.Items[0].Result.SkippedEmpty {
		t.Fatalf("refresh-all item result=%+v", summary.Items[0].Result)
	}
}
