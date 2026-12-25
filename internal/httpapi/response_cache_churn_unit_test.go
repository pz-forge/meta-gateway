package httpapi

import (
	"testing"
	"time"
)

// assertCacheChurnIdentity checks the accounting identity the stats payload
// promises: stored - replaced - evicted_expired - evicted_capacity - cleared
// must equal the live entry count, otherwise "misses >> entries" becomes
// unexplainable (the exact confusion this counter set was added to fix).
func assertCacheChurnIdentity(t *testing.T, c *responseCache) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	want := c.stored
	want -= c.replaced
	want -= c.evictedExpired
	want -= c.evictedCapacity
	want -= c.cleared
	if got := uint64(len(c.entries)); got != want {
		t.Fatalf("entries = %d, identity says %d (stored=%d replaced=%d expired=%d capacity=%d cleared=%d)",
			got, want, c.stored, c.replaced, c.evictedExpired, c.evictedCapacity, c.cleared)
	}
}

// assertCacheBytes re-sums the live entries and checks the cached byte gauge,
// which is what tells an operator how close the cache is to its memory budget.
func assertCacheBytes(t *testing.T, c *responseCache, want int64) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	var sum int64
	for _, el := range c.entries {
		sum += int64(len(el.Value.(*responseCacheEntry).body))
	}
	if sum != want || c.bytes != want {
		t.Fatalf("bytes gauge = %d, live entries sum = %d, want %d", c.bytes, sum, want)
	}
}

// TestResponseCacheChurnCounters walks every way an entry can leave the cache
// and asserts both the individual counter and the reconciliation identity.
func TestResponseCacheChurnCounters(t *testing.T) {
	now := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	c := newResponseCache(time.Minute, 2, 1<<20)
	c.now = func() time.Time { return now }

	// Store two entries: stored=2, entries=2.
	c.put("a", 200, "application/json", []byte(`{"id":"a"}`), nil, time.Minute)
	c.put("b", 200, "application/json", []byte(`{"id":"b"}`), nil, time.Minute)
	if c.stored != 2 || len(c.entries) != 2 {
		t.Fatalf("after two puts: stored=%d entries=%d", c.stored, len(c.entries))
	}
	assertCacheChurnIdentity(t, c)
	assertCacheBytes(t, c, 20)

	// Overwriting the same key counts as a replacement, not growth.
	c.put("a", 200, "application/json", []byte(`{"id":"a2"}`), nil, time.Minute)
	if c.replaced != 1 || len(c.entries) != 2 {
		t.Fatalf("after replace: replaced=%d entries=%d", c.replaced, len(c.entries))
	}
	assertCacheChurnIdentity(t, c)
	assertCacheBytes(t, c, 21)

	// Capacity pressure evicts the least recently used entry (b, because a was
	// just refreshed).
	c.put("c", 200, "application/json", []byte(`{"id":"c"}`), nil, time.Minute)
	if c.evictedCapacity != 1 || len(c.entries) != 2 {
		t.Fatalf("after capacity eviction: capacity=%d entries=%d", c.evictedCapacity, len(c.entries))
	}
	if _, ok := c.get("b"); ok {
		t.Fatal("expected least recently used entry b to be evicted")
	}
	assertCacheChurnIdentity(t, c)
	assertCacheBytes(t, c, 21)

	// Looks that hit an expired entry drop it and count a TTL expiry.
	now = now.Add(2 * time.Minute)
	if _, ok := c.get("a"); ok {
		t.Fatal("expected expired entry a to be dropped")
	}
	if c.evictedExpired != 1 || len(c.entries) != 1 {
		t.Fatalf("after expiry on read: expired=%d entries=%d", c.evictedExpired, len(c.entries))
	}
	assertCacheChurnIdentity(t, c)
	assertCacheBytes(t, c, 10)

	// A put sweeps the remaining expired entry before inserting the new one.
	c.put("d", 200, "application/json", []byte(`{"id":"d"}`), nil, time.Minute)
	if c.evictedExpired != 2 || len(c.entries) != 1 {
		t.Fatalf("after expiry sweep on put: expired=%d entries=%d", c.evictedExpired, len(c.entries))
	}
	assertCacheChurnIdentity(t, c)
	assertCacheBytes(t, c, 10)

	// Admin clears are counted too, and the identity survives an empty cache.
	if n := c.clear(); n != 1 {
		t.Fatalf("clear removed %d entries, want 1", n)
	}
	if c.cleared != 1 || len(c.entries) != 0 {
		t.Fatalf("after clear: cleared=%d entries=%d", c.cleared, len(c.entries))
	}
	assertCacheChurnIdentity(t, c)
	assertCacheBytes(t, c, 0)

	// Bodies over the size cap are rejected before they ever reach the counters.
	tiny := newResponseCache(time.Minute, 4, 4)
	tiny.now = c.now
	tiny.put("big", 200, "application/json", []byte(`{"id":"too-long"}`), nil, time.Minute)
	if tiny.stored != 0 || len(tiny.entries) != 0 {
		t.Fatalf("oversized body stored: stored=%d entries=%d", tiny.stored, len(tiny.entries))
	}
	assertCacheChurnIdentity(t, tiny)

	// The snapshot exposes the counters so the console can show the breakdown.
	stats := c.snapshot()
	if stats.Stored != 5 || stats.Replaced != 1 || stats.EvictedExpired != 2 || stats.EvictedCapacity != 1 || stats.Cleared != 1 {
		t.Fatalf("snapshot counters = %+v", stats)
	}
	if stats.EvictedTotal != stats.EvictedExpired+stats.EvictedCapacity {
		t.Fatalf("evicted_total = %d, want %d", stats.EvictedTotal, stats.EvictedExpired+stats.EvictedCapacity)
	}
	if stats.Bytes != 0 || stats.MaxBodyBytes != 1<<20 {
		t.Fatalf("memory fields = bytes %d, max_body_bytes %d", stats.Bytes, stats.MaxBodyBytes)
	}
}
