package siteprobe

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func TestExternalSyncBackoffAndRecovery(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Site.Create(&domain.Site{Name: "薄荷 API", BaseURL: "https://x666.me/", Platform: "new-api", Status: domain.StatusEnabled}); err != nil {
		t.Fatalf("site: %v", err)
	}
	var healthy atomic.Bool
	var attempts atomic.Int32
	directory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		if !healthy.Load() {
			// 500 is a genuine transient failure. (403/404/410 are handled as
			// "directory unavailable" with a 24h backoff in v4.29.1 and are
			// covered by v429_test.go; this test pins the stepped backoff for
			// the remaining transient statuses.)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		body, _ := json.Marshal(map[string]any{"rows": []map[string]any{{
			"siteName": "薄荷 API", "siteUrl": "https://x666.me/", "rawModelName": "deepseek-v4.1-flash",
			"groupName": "coding", "serviceState": "no_samples", "acquisitionState": "fresh",
			"observedAt": "2026-10-14T09:00:00Z", "collectedAt": "2026-10-14T10:53:03.421Z",
			"successRatio": 0.9687, "requestCount": 10, "successCount": 9, "failureCount": 1,
		}}})
		_, _ = w.Write(body)
	}))
	defer directory.Close()

	base := time.Date(2026, 12, 16, 3, 0, 0, 0, time.UTC)
	now := base
	svc := NewService(db, nil, nil)
	svc.now = func() time.Time { return now }

	// 1st failure: retry after the normal interval.
	if _, _, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err == nil {
		t.Fatal("first attempt should fail")
	}
	state := svc.ExternalSyncState()
	if state.NextRetryAt.IsZero() {
		t.Fatalf("state after failure = %+v, want NextRetryAt set", state)
	}
	// 2nd failure: an hour of backoff.
	now = base.Add(externalSyncInterval + time.Second)
	if _, _, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err == nil {
		t.Fatal("second attempt should fail")
	}
	now = now.Add(30 * time.Minute)
	if _, synced, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err != nil || synced {
		t.Fatalf("mid-backoff attempt was not skipped: synced=%v err=%v", synced, err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("attempts during backoff = %d, want 2", got)
	}
	// 3rd failure: six-hour cap.
	now = now.Add(31 * time.Minute)
	if _, _, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err == nil {
		t.Fatal("third attempt should fail")
	}
	now = now.Add(2 * time.Hour)
	if _, synced, _ := svc.SyncExternalIfDue(context.Background(), directory.URL, now); synced {
		t.Fatal("six-hour backoff was not respected")
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("attempts before six-hour retry = %d, want 3", got)
	}
	now = now.Add(4*time.Hour + 5*time.Second)
	// Directory recovers; the next allowed attempt clears the backoff.
	healthy.Store(true)
	if count, synced, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err != nil || !synced || count != 1 {
		t.Fatalf("recovery attempt: count=%d synced=%v err=%v", count, synced, err)
	}
	state = svc.ExternalSyncState()
	if state.Error != "" || !state.NextRetryAt.IsZero() {
		t.Fatalf("state after recovery = %+v, want error and NextRetryAt cleared", state)
	}
}

func TestExternalSyncFailureBackoffSchedule(t *testing.T) {
	if got := externalSyncFailureBackoff(1); got != externalSyncInterval {
		t.Fatalf("backoff(1) = %v, want %v", got, externalSyncInterval)
	}
	if got := externalSyncFailureBackoff(2); got != time.Hour {
		t.Fatalf("backoff(2) = %v, want 1h", got)
	}
	for _, n := range []int{3, 4, 10} {
		if got := externalSyncFailureBackoff(n); got != 6*time.Hour {
			t.Fatalf("backoff(%d) = %v, want 6h", n, got)
		}
	}
}
