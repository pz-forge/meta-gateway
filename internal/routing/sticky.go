package routing

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// StickyStore keeps a TTL-bounded in-process map of session key -> preferred
// channel. It is the affinity source for sticky routing and is safe for
// concurrent use from the relay path. Entries expire after the configured TTL,
// so a stale binding never pins a channel forever.
type StickyStore struct {
	mu        sync.Mutex
	entries   map[string]stickyEntry
	ttl       time.Duration
	clock     Clock
	nextPrune time.Time
	hits      atomic.Int64
	binds     atomic.Int64
	escapes   atomic.Int64
	prunes    atomic.Int64
}

const maxStickyEntries = 10000

// stickyEvictionSample bounds the work done when the store is full: instead of
// scanning all maxStickyEntries to find the earliest expiry, Bind looks at a
// handful of candidates and drops the one closest to expiring. Go randomises map
// iteration order, so the sample is spread over the map rather than always
// hitting the same few keys.
const stickyEvictionSample = 16

// stickyPruneFloor keeps the amortised prune from running on every Bind when the
// configured TTL is tiny.
const stickyPruneFloor = time.Second

// DefaultStickyTTL is the binding lifetime used when the runtime setting is
// unusable (unset, or left at its placeholder while sticky was off). The store
// is always installed now so that a route can opt a single model in, which
// means a non-positive TTL can reach it from a config that never bothered to
// set one — a zero TTL would expire every binding on the next request.
const DefaultStickyTTL = 30 * time.Minute

type stickyEntry struct {
	ChannelID int64
	ExpiresAt time.Time
}

// StickyStats is the admin-facing summary of sticky routing activity.
type StickyStats struct {
	BoundSessions int   `json:"bound_sessions"`
	Hits          int64 `json:"hits"`
	Binds         int64 `json:"binds"`
	Escapes       int64 `json:"escapes"`
}

// StickyEntrySnapshot is one live affinity binding for the admin UI.
type StickyEntrySnapshot struct {
	Key       string    `json:"key"`
	ChannelID int64     `json:"channel_id"`
	ExpiresAt time.Time `json:"expires_at"`
}

// NewStickyStore creates a sticky store with the given TTL. A nil clock falls
// back to the real system clock.
func NewStickyStore(ttl time.Duration, clock Clock) *StickyStore {
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	if clock == nil {
		clock = systemClock{}
	}
	return &StickyStore{entries: make(map[string]stickyEntry), ttl: ttl, clock: clock}
}

// TTL returns the configured entry lifetime.
func (s *StickyStore) TTL() time.Duration { return s.ttl }

// Lookup returns the bound channel for a session key, expiring stale entries
// on access.
func (s *StickyStore) Lookup(key string, now time.Time) (int64, bool) {
	if key == "" {
		return 0, false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok {
		return 0, false
	}
	if !entry.ExpiresAt.After(now) {
		delete(s.entries, key)
		return 0, false
	}
	return entry.ChannelID, true
}

// Bind records (or refreshes) the affinity between a session key and a
// channel. Refreshing on every successful relay keeps long conversations
// sticky without ever exceeding the TTL window of inactivity.
func (s *StickyStore) Bind(key string, channelID int64, now time.Time) {
	if key == "" || channelID <= 0 {
		return
	}
	s.mu.Lock()
	// Bind runs once per successful relay, so it must not sweep the whole map on
	// every call: at maxStickyEntries that sweep is O(n) work under the mutex
	// every lookup needs. Pruning is amortised instead — a stale entry stays
	// invisible to Lookup and Refresh (both check the expiry themselves), so
	// deferring the sweep never resurrects an expired binding, it only keeps the
	// map from shrinking the moment an entry dies.
	if !now.Before(s.nextPrune) {
		s.pruneLocked(now)
		s.nextPrune = now.Add(s.pruneInterval())
		s.prunes.Add(1)
	}
	if _, exists := s.entries[key]; !exists && len(s.entries) >= maxStickyEntries {
		s.evictOldestLocked()
	}
	s.entries[key] = stickyEntry{ChannelID: channelID, ExpiresAt: now.Add(s.ttl)}
	s.mu.Unlock()
	s.binds.Add(1)
}

// pruneInterval is how often the amortised sweep may run: often enough that dead
// entries do not pile up, rare enough that it stays off the per-request path.
func (s *StickyStore) pruneInterval() time.Duration {
	interval := s.ttl / 4
	if interval < stickyPruneFloor {
		interval = stickyPruneFloor
	}
	if interval > 30*time.Second {
		interval = 30 * time.Second
	}
	return interval
}

// evictOldestLocked frees one slot for a new binding by sampling candidates and
// dropping the one that expires soonest. Expiry is extended on every Bind, so the
// soonest expiry is the least recently used binding.
func (s *StickyStore) evictOldestLocked() {
	var oldestKey string
	var oldest time.Time
	seen := 0
	for candidate, entry := range s.entries {
		if oldestKey == "" || entry.ExpiresAt.Before(oldest) {
			oldestKey = candidate
			oldest = entry.ExpiresAt
		}
		seen++
		if seen >= stickyEvictionSample {
			break
		}
	}
	if oldestKey != "" {
		delete(s.entries, oldestKey)
	}
}

// Refresh extends the binding only when the entry observed at selection time
// is still live and still points at the same channel. A success that lands
// after the binding expired, was evicted, or was rebound elsewhere while the
// request was in flight must not resurrect or overwrite it — only Bind (a
// request that started without a hit, or a failover) may create a binding.
func (s *StickyStore) Refresh(key string, channelID int64, now time.Time) bool {
	if key == "" || channelID <= 0 {
		return false
	}
	s.mu.Lock()
	entry, ok := s.entries[key]
	if !ok || entry.ChannelID != channelID || !entry.ExpiresAt.After(now) {
		if ok && !entry.ExpiresAt.After(now) {
			delete(s.entries, key)
		}
		s.mu.Unlock()
		return false
	}
	s.entries[key] = stickyEntry{ChannelID: channelID, ExpiresAt: now.Add(s.ttl)}
	s.mu.Unlock()
	s.binds.Add(1)
	return true
}

// Unbind drops the affinity for a session key when the stored binding still
// points at channelID, reporting whether an entry was removed. It is used when
// a request succeeded but the response was silently clipped by the upstream
// (a length stop short of the client's output budget): the next turn must be
// free to route to a channel that can deliver the whole answer instead of
// staying pinned to the capping one. A concurrent failover that already
// rebound the session elsewhere is left alone.
func (s *StickyStore) Unbind(key string, channelID int64) bool {
	if key == "" || channelID <= 0 {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry, ok := s.entries[key]
	if !ok || entry.ChannelID != channelID {
		return false
	}
	delete(s.entries, key)
	return true
}

// RecordHit counts a sticky hit; RecordEscape counts a bound session that had
// to fail over (the bound channel was unavailable).
func (s *StickyStore) RecordHit()    { s.hits.Add(1) }
func (s *StickyStore) RecordEscape() { s.escapes.Add(1) }

// Stats returns the current counters and the live bound-session count.
func (s *StickyStore) Stats() StickyStats {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(s.clock.Now())
	return StickyStats{
		BoundSessions: len(s.entries),
		Hits:          s.hits.Load(),
		Binds:         s.binds.Load(),
		Escapes:       s.escapes.Load(),
	}
}

// Snapshot returns live bindings ordered by expiry (bounded) for the admin UI.
func (s *StickyStore) Snapshot(limit int) []StickyEntrySnapshot {
	if limit <= 0 {
		limit = 100
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(s.clock.Now())
	out := make([]StickyEntrySnapshot, 0, len(s.entries))
	for key, entry := range s.entries {
		out = append(out, StickyEntrySnapshot{Key: key, ChannelID: entry.ChannelID, ExpiresAt: entry.ExpiresAt})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ExpiresAt.Before(out[j].ExpiresAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out
}

func (s *StickyStore) pruneLocked(now time.Time) {
	for key, entry := range s.entries {
		if !entry.ExpiresAt.After(now) {
			delete(s.entries, key)
		}
	}
}
