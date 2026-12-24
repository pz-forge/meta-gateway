package discovery_test

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/crypto"
	"github.com/lan/meta-gateway/internal/discovery"
)

func modelsJSON(n int) string {
	var b strings.Builder
	b.WriteString(`{"data":[`)
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `{"id":"model-%03d"}`, i)
	}
	b.WriteString(`]}`)
	return b.String()
}

// Production channel 50 alternated between truncated and full model catalogues,
// recording 1000+ model additions and removals per day. A snapshot that
// collapses to less than half of the previous catalogue must be held like a
// partial snapshot for one round, then committed if the smaller list persists.
func TestRefreshHoldsSuspiciousShrinkForOneRound(t *testing.T) {
	var catalogue atomic.Int32
	catalogue.Store(40)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, modelsJSON(int(catalogue.Load())))
	}))
	defer upstream.Close()
	db, service, channelID := setupService(t, upstream.URL, "openai-compatible")

	if _, err := service.Refresh(t.Context(), channelID); err != nil {
		t.Fatal(err)
	}
	if models, err := db.DiscoveredModel.List(&channelID); err != nil || len(models) != 40 {
		t.Fatalf("initial snapshot models=%d err=%v, want 40", len(models), err)
	}

	catalogue.Store(5)
	first, err := service.Refresh(t.Context(), channelID)
	if err != nil {
		t.Fatal(err)
	}
	if !first.ShrinkGuard {
		t.Fatalf("first collapse not guarded: %+v", first)
	}
	models, err := db.DiscoveredModel.List(&channelID)
	if err != nil || len(models) != 40 {
		t.Fatalf("guarded snapshot models=%d err=%v, want 40 kept", len(models), err)
	}
	changes, err := db.ModelChanges()
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range changes.Items {
		if item.Kind == "removed" && item.Confirmed {
			t.Fatalf("guarded snapshot confirmed a removal: %+v", item)
		}
	}

	// The same smaller list on the next round is accepted.
	second, err := service.Refresh(t.Context(), channelID)
	if err != nil {
		t.Fatal(err)
	}
	if second.ShrinkGuard {
		t.Fatalf("second collapse still guarded: %+v", second)
	}
	models, err = db.DiscoveredModel.List(&channelID)
	if err != nil || len(models) != 5 {
		t.Fatalf("confirmed smaller snapshot models=%d err=%v, want 5", len(models), err)
	}
	channel, err := db.Channel.GetByID(channelID)
	if err != nil {
		t.Fatal(err)
	}
	if channel.ModelsCSV != "model-000,model-001,model-002,model-003,model-004" {
		t.Fatalf("models_csv=%q", channel.ModelsCSV)
	}
}

// A moderate shrink (40 -> 30) is a normal catalogue edit and is not held.
func TestRefreshAcceptsModerateShrinkImmediately(t *testing.T) {
	var catalogue atomic.Int32
	catalogue.Store(40)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, modelsJSON(int(catalogue.Load())))
	}))
	defer upstream.Close()
	db, service, channelID := setupService(t, upstream.URL, "openai-compatible")
	if _, err := service.Refresh(t.Context(), channelID); err != nil {
		t.Fatal(err)
	}
	catalogue.Store(30)
	result, err := service.Refresh(t.Context(), channelID)
	if err != nil {
		t.Fatal(err)
	}
	if result.ShrinkGuard {
		t.Fatalf("moderate shrink guarded: %+v", result)
	}
	if models, err := db.DiscoveredModel.List(&channelID); err != nil || len(models) != 30 {
		t.Fatalf("models=%d err=%v, want 30", len(models), err)
	}
}

// The shrink guard counter must survive a process restart: a channel whose
// catalogue genuinely collapsed is accepted on the second round even if the
// gateway was redeployed in between.
func TestShrinkGuardSurvivesRestart(t *testing.T) {
	var catalogue atomic.Int32
	catalogue.Store(40)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, modelsJSON(int(catalogue.Load())))
	}))
	defer upstream.Close()
	db, service, channelID := setupService(t, upstream.URL, "openai-compatible")

	if _, err := service.Refresh(t.Context(), channelID); err != nil {
		t.Fatal(err)
	}
	catalogue.Store(5)
	first, err := service.Refresh(t.Context(), channelID)
	if err != nil {
		t.Fatal(err)
	}
	if !first.ShrinkGuard {
		t.Fatalf("first collapse not guarded: %+v", first)
	}

	// Simulate a restart: a brand new Service on the same database.
	enc, _ := crypto.New("discovery-test-key")
	restarted := discovery.New(db, enc, adapters.NewRegistry(nil))
	second, err := restarted.Refresh(t.Context(), channelID)
	if err != nil {
		t.Fatal(err)
	}
	if second.ShrinkGuard {
		t.Fatalf("shrink guard restarted from zero: %+v", second)
	}
	models, err := db.DiscoveredModel.List(&channelID)
	if err != nil || len(models) != 5 {
		t.Fatalf("models=%d err=%v, want 5 after restart", len(models), err)
	}
}
