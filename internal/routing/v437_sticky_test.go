package routing

import (
	"testing"
	"time"
)

// TestStickyRefreshExtendsLiveBinding proves that a success landing while the
// selection-time binding is still live and unchanged extends it past the
// original TTL window and counts as a bind.
func TestStickyRefreshExtendsLiveBinding(t *testing.T) {
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	store := NewStickyStore(10*time.Minute, fakeClock{now: now})
	store.Bind("sess-1", 42, now)

	later := now.Add(9 * time.Minute)
	if !store.Refresh("sess-1", 42, later) {
		t.Fatal("refresh of a live matching binding must succeed")
	}
	// The original window ended at now+10m; the refresh moved the expiry to
	// later+10m, so a lookup past the old boundary must still hit.
	if id, ok := store.Lookup("sess-1", now.Add(15*time.Minute)); !ok || id != 42 {
		t.Fatalf("refreshed binding must survive past the original TTL, got id=%d ok=%v", id, ok)
	}
	if _, ok := store.Lookup("sess-1", later.Add(10*time.Minute+time.Nanosecond)); ok {
		t.Fatal("refreshed binding must expire after the extended window")
	}
	// One Bind (fixture) + one successful Refresh == two binds.
	if got := store.Stats().Binds; got != 2 {
		t.Fatalf("expected 2 binds (bind + refresh), got %d", got)
	}
}

// TestStickyRefreshDropsExpiredBinding proves a late success for an expired
// binding neither resurrects the entry nor counts as a bind.
func TestStickyRefreshDropsExpiredBinding(t *testing.T) {
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	store := NewStickyStore(10*time.Minute, fakeClock{now: now})
	store.Bind("sess-1", 42, now)

	late := now.Add(11 * time.Minute)
	if store.Refresh("sess-1", 42, late) {
		t.Fatal("refresh of an expired binding must fail")
	}
	if _, ok := store.Lookup("sess-1", late); ok {
		t.Fatal("expired binding must be gone after a failed refresh")
	}
	if got := store.Stats().Binds; got != 1 {
		t.Fatalf("failed refresh must not count as a bind, got %d", got)
	}
}

// TestStickyRefreshKeepsReboundChannel proves a success for the original channel
// cannot steal a binding that meanwhile moved to another channel (a concurrent
// failover).
func TestStickyRefreshKeepsReboundChannel(t *testing.T) {
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	store := NewStickyStore(10*time.Minute, fakeClock{now: now})
	store.Bind("sess-1", 7, now)
	// A concurrent failover rebound the session to channel 9 while an in-flight
	// request that had hit channel 7 was still running.
	store.Bind("sess-1", 9, now)

	if store.Refresh("sess-1", 7, now.Add(time.Minute)) {
		t.Fatal("refresh must not overwrite a binding that moved to another channel")
	}
	if id, ok := store.Lookup("sess-1", now.Add(time.Minute)); !ok || id != 9 {
		t.Fatalf("binding must stay on channel 9, got id=%d ok=%v", id, ok)
	}
}

// TestStickyRefreshRejectsInvalidInput covers the guard clauses.
func TestStickyRefreshRejectsInvalidInput(t *testing.T) {
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	store := NewStickyStore(time.Minute, fakeClock{now: now})
	if store.Refresh("", 1, now) {
		t.Fatal("empty key must not refresh")
	}
	store.Bind("sess-1", 1, now)
	if store.Refresh("sess-1", 0, now) {
		t.Fatal("non-positive channel must not refresh")
	}
	if store.Refresh("missing", 1, now) {
		t.Fatal("missing key must not refresh")
	}
}
