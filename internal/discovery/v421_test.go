package discovery_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/discovery"
	"github.com/lan/meta-gateway/internal/domain"
)

func TestRefreshAllSilentReconcileDoesNotPersistHealth(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":[{"id":"model-a"},{"id":"model-b"}]}`)
	}))
	defer upstream.Close()
	db, service, channelID := setupService(t, upstream.URL, "openai-compatible")

	summary, err := service.RefreshAll(discovery.WithoutProbePersistence(t.Context()))
	if err != nil {
		t.Fatal(err)
	}
	if summary == nil || len(summary.Items) != 1 {
		t.Fatalf("summary=%+v", summary)
	}
	channel, err := db.Channel.GetByID(channelID)
	if err != nil {
		t.Fatal(err)
	}
	if channel.ModelsCSV != "model-a,model-b" {
		t.Fatalf("silent refresh did not reconcile models: %q", channel.ModelsCSV)
	}
	models, err := db.DiscoveredModel.List(&channelID)
	if err != nil {
		t.Fatal(err)
	}
	if len(models) != 2 {
		t.Fatalf("discovered models=%d, want 2", len(models))
	}
	overviews, err := db.Channel.ListOverviews(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(overviews) != 1 || overviews[0].LastProbeAt != nil {
		t.Fatalf("silent refresh persisted channel health: %+v", overviews)
	}
	points, err := db.HealthHistory.Recent(channelID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(points) != 0 {
		t.Fatalf("silent refresh persisted %d health history rows", len(points))
	}

	// Auto-disabled channels belong to the recovery loop: silent discovery
	// skips them instead of probing them without persistence.
	if _, err := db.Channel.AutoDisable(channelID); err != nil {
		t.Fatal(err)
	}
	summary, err = service.RefreshAll(discovery.WithoutProbePersistence(t.Context()))
	if err != nil {
		t.Fatal(err)
	}
	if summary.SkippedCount != 1 {
		t.Fatalf("auto-disabled channel not skipped: %+v", summary)
	}
	channel, err = db.Channel.GetByID(channelID)
	if err != nil {
		t.Fatal(err)
	}
	if channel.Status != domain.StatusAutoDisabled {
		t.Fatalf("silent discovery changed auto-disabled status: %s", channel.Status)
	}
	points, err = db.HealthHistory.Recent(channelID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(points) != 0 {
		t.Fatalf("silent refresh on auto-disabled persisted %d history rows", len(points))
	}
	// Persistent RefreshAll still updates health as before.
	if _, err := service.RefreshAll(discovery.WithoutProbePersistence(t.Context())); err != nil {
		t.Fatal(err)
	}
	models, err = db.DiscoveredModel.List(&channelID)
	if err != nil || len(models) != 2 {
		t.Fatalf("discovered models after silent refresh: %+v err=%v", models, err)
	}
	if channel.ModelsCSV != "model-a,model-b" {
		t.Fatalf("models csv after silent refresh: %q", channel.ModelsCSV)
	}
}
