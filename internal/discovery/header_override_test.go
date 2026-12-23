package discovery_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestRefreshSendsChannelHeaderOverride(t *testing.T) {
	var saw atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Channel-Header") != "mg-test" || r.Header.Get("User-Agent") != "MetaGateway/Test" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		saw.Store(true)
		_, _ = io.WriteString(w, modelsJSON(3))
	}))
	defer upstream.Close()
	db, service, channelID := setupService(t, upstream.URL, "openai-compatible")
	ch, err := db.Channel.GetByID(channelID)
	if err != nil {
		t.Fatal(err)
	}
	ch.HeaderOverride = `{"X-Channel-Header":"mg-test","User-Agent":"MetaGateway/Test"}`
	if err := db.Channel.Update(ch); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Refresh(t.Context(), channelID); err != nil {
		t.Fatal(err)
	}
	if !saw.Load() {
		t.Fatal("model listing did not send the channel header_override")
	}
	models, err := db.DiscoveredModel.List(&channelID)
	if err != nil || len(models) != 3 {
		t.Fatalf("models=%d err=%v, want 3", len(models), err)
	}
}
