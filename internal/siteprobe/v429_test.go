package siteprobe

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// TestExternalSyncUnavailableBackoff pins the v4.29.1 change: a third-party
// directory that answers 403/404/410 is left alone for a full day instead of
// stepping the transient failure backoff (15m/1h/6h), and it must NOT bump
// externalFailures, so a directory that later flips to a genuine transient
// error restarts at the normal interval.
func TestExternalSyncUnavailableBackoff(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Site.Create(&domain.Site{Name: "薄荷 API", BaseURL: "https://x666.me/", Platform: "new-api", Status: domain.StatusEnabled}); err != nil {
		t.Fatalf("site: %v", err)
	}

	var attempts atomic.Int32
	var status atomic.Int32
	status.Store(http.StatusGone)
	directory := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.WriteHeader(int(status.Load()))
	}))
	defer directory.Close()

	base := time.Date(2026, 12, 17, 3, 0, 0, 0, time.UTC)
	now := base
	svc := NewService(db, nil, nil)
	svc.now = func() time.Time { return now }

	// 410 Gone: fails, schedules the long "unavailable" backoff.
	if _, _, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err == nil {
		t.Fatal("gone attempt should fail")
	}
	if got := svc.ExternalSyncState().NextRetryAt.Sub(now); got != externalSyncUnavailableBackoff {
		t.Fatalf("410: NextRetryAt - now = %v, want %v", got, externalSyncUnavailableBackoff)
	}

	// Well inside the 24h window: still skipped, no extra HTTP attempt.
	now = now.Add(12 * time.Hour)
	if _, synced, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err != nil || synced {
		t.Fatalf("mid-backoff attempt was not skipped: synced=%v err=%v", synced, err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempts during backoff = %d, want 1", got)
	}

	// Past the window the directory now answers 403: also "unavailable", so it
	// gets the same 24h backoff rather than the stepped one.
	now = now.Add(12*time.Hour + time.Second)
	status.Store(http.StatusForbidden)
	if _, _, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err == nil {
		t.Fatal("403 attempt should fail")
	}
	if got := svc.ExternalSyncState().NextRetryAt.Sub(now); got != externalSyncUnavailableBackoff {
		t.Fatalf("403: NextRetryAt - now = %v, want %v", got, externalSyncUnavailableBackoff)
	}

	// A genuine transient 500 past that window restarts at the normal interval:
	// the unavailable answers never bumped externalFailures.
	now = now.Add(24*time.Hour + time.Second)
	status.Store(http.StatusInternalServerError)
	if _, _, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err == nil {
		t.Fatal("500 attempt should fail")
	}
	if got := svc.ExternalSyncState().NextRetryAt.Sub(now); got != externalSyncInterval {
		t.Fatalf("after unavailable->500, NextRetryAt - now = %v, want %v", got, externalSyncInterval)
	}
}

// TestGetBodyProbeStatusError pins that getBody surfaces any non-2xx status as a
// *probeStatusError carrying the status code, so the directory sync can apply
// status-specific retry policy. The rendered message is unchanged.
func TestGetBodyProbeStatusError(t *testing.T) {
	for _, status := range []int{
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusGone,
		http.StatusInternalServerError,
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
		}))
		_, err := getBody(context.Background(), srv.Client(), srv.URL)
		srv.Close()
		var se *probeStatusError
		if !errors.As(err, &se) {
			t.Fatalf("status %d: err = %v, want *probeStatusError", status, err)
		}
		if se.status != status {
			t.Fatalf("status %d: carried status = %d", status, se.status)
		}
	}
}
