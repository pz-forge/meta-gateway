package httpapi

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

type healthClearCall struct {
	memberID     int64
	channelID    int64
	accountError bool
}

type recordingHealthClearer struct {
	calls []healthClearCall
}

func (r *recordingHealthClearer) ClearMemberRuntime(memberID, channelID int64, accountError bool) {
	r.calls = append(r.calls, healthClearCall{memberID: memberID, channelID: channelID, accountError: accountError})
}

func TestClearRouteMemberHealthResetsRuntimeState(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	channelID, err := db.Channel.Create(&domain.Channel{Name: "upstream", Status: domain.StatusEnabled, ModelSyncMode: domain.ModelSyncModeAuto, Weight: 100})
	if err != nil {
		t.Fatal(err)
	}
	routeID, err := db.Route.Create(&domain.Route{ModelPattern: "gpt-*", Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	memberID, err := db.RouteMember.Create(&domain.RouteMember{RouteID: routeID, ChannelID: channelID, Enabled: true, GroupName: "default", Weight: 100})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.RouteMember.RecordFailure(memberID, time.Now(), time.Hour, "account_error"); err != nil {
		t.Fatal(err)
	}

	clearer := &recordingHealthClearer{}
	h := &AdminHandler{db: db}
	h.SetMemberHealthClearer(clearer)
	router := chi.NewRouter()
	router.Route("/admin", h.Register)

	resp := httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodPost, fmt.Sprintf("/admin/route-members/%d/clear-health", memberID), nil))
	if resp.Code != http.StatusOK {
		t.Fatalf("clear-health: %d %s", resp.Code, resp.Body)
	}
	if len(clearer.calls) != 1 {
		t.Fatalf("clear-health called ClearMemberRuntime %d times, want 1", len(clearer.calls))
	}
	if got := clearer.calls[0]; got != (healthClearCall{memberID: memberID, channelID: channelID, accountError: true}) {
		t.Fatalf("clear-health runtime call = %+v, want member %d channel %d accountError true", got, memberID, channelID)
	}

	// Deleting a missing member is a 404 and must not touch runtime state.
	resp = httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodDelete, "/admin/route-members/999999", nil))
	if resp.Code != http.StatusNotFound {
		t.Fatalf("delete missing member: %d %s", resp.Code, resp.Body)
	}
	if len(clearer.calls) != 1 {
		t.Fatalf("delete missing member called ClearMemberRuntime, calls=%d", len(clearer.calls))
	}

	resp = httptest.NewRecorder()
	router.ServeHTTP(resp, httptest.NewRequest(http.MethodDelete, fmt.Sprintf("/admin/route-members/%d", memberID), nil))
	if resp.Code != http.StatusOK {
		t.Fatalf("delete member: %d %s", resp.Code, resp.Body)
	}
	if len(clearer.calls) != 2 {
		t.Fatalf("delete member called ClearMemberRuntime %d times, want 2", len(clearer.calls))
	}
	if got := clearer.calls[1]; got != (healthClearCall{memberID: memberID, channelID: channelID, accountError: false}) {
		t.Fatalf("delete runtime call = %+v, want member %d channel %d accountError false", got, memberID, channelID)
	}
}
