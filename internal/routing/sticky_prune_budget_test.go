package routing

import (
	"fmt"
	"testing"
	"time"
)

// TestStickyPruneIsAmortised pins the hot-path budget: Bind runs once per
// successful relay, so it must not sweep the whole map every time. One sweep per
// prune interval is enough, because Lookup and Refresh check expiry themselves
// and never resurrect a stale binding.
func TestStickyPruneIsAmortised(t *testing.T) {
	now := time.Date(2026, 12, 25, 2, 0, 0, 0, time.UTC)
	store := NewStickyStore(10*time.Minute, fakeClock{now: now})

	for i := 0; i < 200; i++ {
		store.Bind(fmt.Sprintf("session-%d", i), int64(i%7+1), now)
	}
	if got := store.prunes.Load(); got > 1 {
		t.Fatalf("prunes = %d after 200 binds at a single instant, want at most 1", got)
	}
	if got := store.binds.Load(); got != 200 {
		t.Fatalf("binds = %d, want 200", got)
	}

	// Nothing has expired yet: a sweep now would be pure waste.
	before := store.prunes.Load()
	store.Bind("session-late", 1, now.Add(time.Second))
	if got := store.prunes.Load(); got != before {
		t.Fatalf("prunes moved from %d to %d inside the interval", before, got)
	}

	// Past the interval the sweep has to happen again, and it must clear the
	// entries that expired in the meantime.
	later := now.Add(time.Hour)
	store.Bind("session-next", 2, later)
	if store.prunes.Load() != before+1 {
		t.Fatalf("prunes = %d, want %d after crossing the interval", store.prunes.Load(), before+1)
	}
	if got := store.liveLen(later); got > 2 {
		t.Fatalf("live entries = %d after the sweep, want the 2 fresh bindings", got)
	}
}

// TestStickyBindKeepsCapWithBoundedEviction checks the sample-based eviction: the
// cap still holds exactly and the newest binding is always kept, without scanning
// the whole map.
func TestStickyBindKeepsCapWithBoundedEviction(t *testing.T) {
	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	store := NewStickyStore(time.Hour, fakeClock{now: now})

	for i := 0; i < maxStickyEntries; i++ {
		store.Bind(fmt.Sprintf("session-%d", i), 1, now)
	}
	store.Bind("session-newest", 9, now)

	store.mu.Lock()
	size := len(store.entries)
	newest, ok := store.entries["session-newest"]
	store.mu.Unlock()

	if size != maxStickyEntries {
		t.Fatalf("entries = %d, want the cap %d", size, maxStickyEntries)
	}
	if !ok {
		t.Fatal("the newest binding was evicted by its own insert")
	}
	if newest.ChannelID != 9 {
		t.Fatalf("newest channel = %d, want 9", newest.ChannelID)
	}
}

// TestStickyDeferredPruneDoesNotResurrectDeadEntries proves skipping the sweep
// cannot make an expired binding look live again.
func TestStickyDeferredPruneDoesNotResurrectDeadEntries(t *testing.T) {
	now := time.Date(2026, 12, 25, 4, 0, 0, 0, time.UTC)
	store := NewStickyStore(time.Minute, fakeClock{now: now})
	store.Bind("session-dead", 3, now)

	// Well past the TTL but inside the amortised prune interval from the point of
	// view of the entries: the binding is dead even though no sweep has run.
	stale := now.Add(3 * time.Minute)
	if _, ok := store.Lookup("session-dead", stale); ok {
		t.Fatal("expired binding was served before any sweep ran")
	}
	if ok := store.Refresh("session-dead", 3, stale); ok {
		t.Fatal("expired binding was refreshed before any sweep ran")
	}
	store.Bind("session-fresh", 4, stale)
	if _, ok := store.Lookup("session-fresh", stale); !ok {
		t.Fatal("fresh binding not visible")
	}
}

// liveLen reports how many entries are still unexpired at now.
func (s *StickyStore) liveLen(now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	live := 0
	for _, entry := range s.entries {
		if entry.ExpiresAt.After(now) {
			live++
		}
	}
	return live
}
