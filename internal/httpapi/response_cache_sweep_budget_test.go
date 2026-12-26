package httpapi

import (
	"net/http"
	"testing"
	"time"
)

// fakeCacheClock lets the tests move time without sleeping.
type fakeCacheClock struct{ now time.Time }

func (f *fakeCacheClock) Now() time.Time { return f.now }

func (f *fakeCacheClock) Advance(d time.Duration) { f.now = f.now.Add(d) }

func newTestCache(maxEntries int, ttl time.Duration) (*responseCache, *fakeCacheClock) {
	clock := &fakeCacheClock{now: time.Date(2026, 12, 25, 5, 0, 0, 0, time.UTC)}
	cache := newResponseCache(ttl, maxEntries, 1<<20)
	cache.now = clock.Now
	return cache, clock
}

// TestCachePutDoesNotSweepTheWholeList pins the hot-path budget: a put must not
// walk every entry to look for expired ones. Cache writes happen on every
// cacheable response, under the same mutex lookups need.
func TestCachePutDoesNotSweepTheWholeList(t *testing.T) {
	cache, _ := newTestCache(1000, time.Hour)
	for i := 0; i < 400; i++ {
		cache.put(string(rune('a'+i%26))+string(rune('a'+i/26)), http.StatusOK, "application/json", []byte(`{"ok":true}`), http.Header{}, time.Hour)
	}

	// The first store may sweep (nothing has expired yet, so it walks once); every
	// store after it, inside the sweep interval and below capacity, must be O(1).
	cache.mu.Lock()
	cache.sweepVisits = 0
	cache.mu.Unlock()

	for i := 0; i < 50; i++ {
		cache.put("fresh-"+string(rune('a'+i)), http.StatusOK, "application/json", []byte(`{"ok":true}`), http.Header{}, time.Hour)
	}

	cache.mu.Lock()
	visits := cache.sweepVisits
	cache.mu.Unlock()
	if visits != 0 {
		t.Fatalf("sweepVisits = %d across 50 puts below capacity and inside the interval, want 0", visits)
	}
}

// TestCacheFullStoresSweepBoundedly keeps the bounded sample at capacity: with a
// full table the walk stays within the budget rather than scanning everything.
func TestCacheFullStoresSweepBoundedly(t *testing.T) {
	cache, clock := newTestCache(100, time.Minute)
	for i := 0; i < 100; i++ {
		cache.put("k"+string(rune('a'+i%26))+string(rune('a'+i/26)), http.StatusOK, "application/json", []byte(`{"ok":true}`), http.Header{}, time.Minute)
	}

	cache.mu.Lock()
	cache.sweepVisits = 0
	cache.nextSweep = clock.Now().Add(time.Hour) // pretend the scheduled sweep is not due
	cache.mu.Unlock()

	cache.put("newest", http.StatusOK, "application/json", []byte(`{"ok":true}`), http.Header{}, time.Minute)

	cache.mu.Lock()
	visits := cache.sweepVisits
	size := len(cache.entries)
	_, newest := cache.entries["newest"]
	cache.mu.Unlock()

	if visits > responseCacheSweepBudget {
		t.Fatalf("sweepVisits = %d on a full-cache put, want at most the budget %d", visits, responseCacheSweepBudget)
	}
	if size != 100 {
		t.Fatalf("entries = %d, want the cap 100", size)
	}
	if !newest {
		t.Fatal("the newly stored entry was evicted by its own insert")
	}
}

// TestCacheScheduledSweepStillReclaims makes sure the amortised sweep does happen:
// once the interval passes, expired entries are dropped and the counter moves.
func TestCacheScheduledSweepStillReclaims(t *testing.T) {
	cache, clock := newTestCache(500, 30*time.Second)
	for i := 0; i < 40; i++ {
		cache.put("k"+string(rune('a'+i)), http.StatusOK, "application/json", []byte(`{"ok":true}`), http.Header{}, 30*time.Second)
	}
	clock.Advance(2 * time.Minute)
	cache.put("after", http.StatusOK, "application/json", []byte(`{"ok":true}`), http.Header{}, 30*time.Second)

	cache.mu.Lock()
	size := len(cache.entries)
	expired := cache.evictedExpired
	cache.mu.Unlock()
	if size != 1 {
		t.Fatalf("entries = %d after the scheduled sweep, want only the fresh entry", size)
	}
	if expired != 40 {
		t.Fatalf("evictedExpired = %d, want 40", expired)
	}
}

// TestCacheSnapshotReportsLiveEntries keeps the admin view honest now that put
// sweeps on an interval instead of every write.
func TestCacheSnapshotReportsLiveEntries(t *testing.T) {
	cache, clock := newTestCache(500, 30*time.Second)
	for i := 0; i < 12; i++ {
		cache.put("k"+string(rune('a'+i)), http.StatusOK, "application/json", []byte(`{"ok":true}`), http.Header{}, 30*time.Second)
	}
	clock.Advance(time.Minute)

	if got := cache.snapshot().Entries; got != 0 {
		t.Fatalf("snapshot Entries = %d, want 0 once every entry expired", got)
	}
}
