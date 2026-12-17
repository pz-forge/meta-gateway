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

// TestExternalSyncGoneDirectoryBackoff pins the v4.29.0 change: a third-party
// directory that answers 404/410 is gone for good, so the scheduled round must
// back it off for a full day instead of stepping the transient failure backoff
// (15m/1h/6h) — and it must NOT bump externalFailures, so a directory that
// later flips to a transient error restarts at the normal interval.
func TestExternalSyncGoneDirectoryBackoff(t *testing.T) {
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

	// 410 Gone: fails, schedules the long "gone" backoff.
	if _, _, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err == nil {
		t.Fatal("gone attempt should fail")
	}
	st := svc.ExternalSyncState()
	if got := st.NextRetryAt.Sub(now); got != externalSyncGoneBackoff {
		t.Fatalf("NextRetryAt - now = %v, want %v", got, externalSyncGoneBackoff)
	}

	// Well inside the 24h window: still skipped, no extra HTTP attempt.
	now = now.Add(12 * time.Hour)
	if _, synced, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err != nil || synced {
		t.Fatalf("mid-backoff attempt was not skipped: synced=%v err=%v", synced, err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempts during gone backoff = %d, want 1", got)
	}

	// Past the gone window the directory flips to a transient 403: the failures
	// counter was never bumped by the gone response, so the next failure restarts
	// at the normal interval, not the 6h cap.
	now = now.Add(12*time.Hour + time.Second)
	status.Store(http.StatusForbidden)
	if _, _, err := svc.SyncExternalIfDue(context.Background(), directory.URL, now); err == nil {
		t.Fatal("transient attempt should fail")
	}
	st = svc.ExternalSyncState()
	if got := st.NextRetryAt.Sub(now); got != externalSyncInterval {
		t.Fatalf("after gone->transient, NextRetryAt - now = %v, want %v", got, externalSyncInterval)
	}
}

// TestGetBodyPermanentlyGoneError pins that 404/410 are surfaced as
// *permanentlyGoneError (so retry spreaders can tell "removed" from "down"),
// while transient statuses stay plain errors.
func TestGetBodyPermanentlyGoneError(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusGone} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
		}))
		_, err := getBody(context.Background(), srv.Client(), srv.URL)
		srv.Close()
		var gone *permanentlyGoneError
		if !errors.As(err, &gone) {
			t.Fatalf("status %d: err = %v, want *permanentlyGoneError", status, err)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	_, err := getBody(context.Background(), srv.Client(), srv.URL)
	srv.Close()
	if err == nil {
		t.Fatal("403 should be an error")
	}
	var gone *permanentlyGoneError
	if errors.As(err, &gone) {
		t.Fatalf("403 classified as permanently gone: %v", err)
	}
}
