package discovery_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestRefreshAllSkipsProbeDisabledChannels(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, `{"data":[{"id":"model-a"}]}`)
	}))
	defer upstream.Close()
	db, service, channelID := setupService(t, upstream.URL, "openai-compatible")

	channel, err := db.Channel.GetByID(channelID)
	if err != nil {
		t.Fatal(err)
	}
	channel.ProbeDisabled = true
	if err := db.Channel.Update(channel); err != nil {
		t.Fatal(err)
	}

	summary, err := service.RefreshAll(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if summary.SkippedCount != 1 || summary.SuccessCount != 0 || summary.FailureCount != 0 {
		t.Fatalf("summary = %+v, want 1 skipped", summary)
	}
	if len(summary.Items) != 1 || !summary.Items[0].Skipped || summary.Items[0].ChannelID != channelID {
		t.Fatalf("items = %+v", summary.Items)
	}
	if calls.Load() != 0 {
		t.Fatalf("upstream got %d calls for a probe_disabled channel, want 0", calls.Load())
	}

	// Explicit single-channel refresh from the console remains allowed.
	result, err := service.Refresh(t.Context(), channelID)
	if err != nil {
		t.Fatalf("explicit refresh: %v", err)
	}
	if result == nil || strings.Join(result.Models, ",") != "model-a" || calls.Load() != 1 {
		t.Fatalf("result=%+v calls=%d", result, calls.Load())
	}
}
