package httpapi

import (
	"bytes"
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/store"
)

// responseCache is an in-memory, exact-match response cache for non-streaming
// relay requests. It exists to make deterministic re-sends (agent retries,
// replayed prompts, health-check prompts) free: byte-identical request body,
// same surface, one request within the TTL window, answered from memory
// without calling upstream at all.
//
// It is deliberately narrow so it can never serve stale or "almost the same"
// data:
//   - exact body match (SHA-256 over path + body), no fuzzy/semantic matching;
//   - only non-streaming 2xx JSON responses that fit under maxBody;
//   - only requests that ask for deterministic output (temperature absent or 0,
//     top_p absent/1, top_k absent/0);
//   - only the text surfaces (chat/completions/completions/embeddings/
//     responses/messages), never images/audio or count_tokens;
//   - opted in per request with X-Meta-Cache-Control: <seconds>, or globally
//     via RELAY_RESPONSE_CACHE_SECONDS (0 = off by default).
type responseCache struct {
	mu         sync.Mutex
	entries    map[string]*list.Element
	order      *list.List
	inflight   map[string]*inflightCall
	maxEntries int
	maxBody    int64
	defaultTTL time.Duration
	// coalesce enables in-flight request merging (singleflight) for
	// cache-eligible misses: one leader calls upstream, the rest wait for it.
	coalesce bool
	// allowSampling relaxes the deterministic-output rule so requests with
	// temperature > 0 can use the exact-match cache. Off by default because
	// replaying a sampled response is still exact-body replay, but callers
	// may not expect a sampled request to be served from memory.
	allowSampling bool
	now           func() time.Time
	// Lifetime counters for the admin stats surface. hits counts direct cache
	// replays only; coalesced counts singleflight followers answered from an
	// in-flight leader without hitting the stored cache; misses counts
	// cache-eligible requests that had to call upstream. saved* accumulates
	// the token usage the cached response originally billed to upstream, i.e.
	// an estimate of what a hit/coalesced replay avoided. skipped* explains why
	// requests bypassed the cache before the lookup; unstored* explains
	// cache-eligible misses whose response never made it into the cache. When a persistence sink is attached these
	// accumulate across restarts (loaded on startup, flushed periodically);
	// startedAt still records when this generation of counters began, while
	// persistedSince records when the cumulative window started.
	hits                  uint64
	coalesced             uint64
	misses                uint64
	savedPromptTokens     uint64
	savedCompletionTokens uint64
	skippedPath           uint64
	skippedSampling       uint64
	skippedNoStore        uint64
	skippedInvalid        uint64
	unstoredError         uint64
	unstoredStatus        uint64
	unstoredOverflow      uint64
	unstoredCanceled      uint64
	// unstoredIncomplete counts deliveries the forwarding layer did not confirm
	// as a complete, terminal answer (silent upstream truncation, an error frame
	// inside an otherwise 2xx stream, a duplicate-reasoning guard). Such a body
	// must never be replayed from cache.
	unstoredIncomplete uint64
	// Entry lifecycle counters for the current process generation (entries
	// live in memory, so they reset together on restart and are deliberately
	// not persisted). They close the accounting identity
	// stored - replaced - evictedExpired - evictedCapacity - cleared == entries
	// so "misses >> entries" is explained by churn (TTL expiry, LRU capacity,
	// admin clears) instead of looking like a leak.
	stored          uint64
	replaced        uint64
	evictedExpired  uint64
	evictedCapacity uint64
	cleared         uint64
	// nextSweep bounds how often put may walk the whole LRU list to reclaim
	// expired entries; sweepVisits counts the entries that walk actually touched
	// so the hot-path budget stays observable.
	nextSweep   time.Time
	sweepVisits uint64
	// bytes is the body payload currently held by live entries (sum of
	// len(entry.body)). With maxEntries × maxBody as the hard ceiling, this is
	// the number an operator needs to tell how close the cache is to its
	// memory budget and why capacity eviction starts.
	bytes     int64
	startedAt time.Time
	// persistSince is when the cumulative window began; sink/lastSaved back the
	// optional durability of the counters above (entries stay in memory).
	persistSince time.Time
	sink         responseCacheTotalsSink
	lastSaved    store.ResponseCacheTotals
	flushMu      sync.Mutex
}

// responseCacheTotalsSink is the slice of the store the cache needs to keep its
// lifetime counters across restarts. *store.DB satisfies it.
type responseCacheTotalsSink interface {
	LoadResponseCacheTotals() (store.ResponseCacheTotals, bool, error)
	SaveResponseCacheTotals(store.ResponseCacheTotals) error
}

// responseCacheTotalsFlushInterval is how often dirty counters are written
// back; the graceful shutdown path also flushes once.
const responseCacheTotalsFlushInterval = 15 * time.Second

// attachPersistence folds the cumulative counters written by previous
// generations into this cache and starts a background flusher. Cached entries
// stay in memory on purpose: a restart is also a cache flush.
func (c *responseCache) attachPersistence(sink responseCacheTotalsSink) {
	if c == nil || sink == nil {
		return
	}
	c.mu.Lock()
	c.sink = sink
	c.mu.Unlock()
	totals, found, err := sink.LoadResponseCacheTotals()
	if err != nil {
		log.Printf("proxy: response cache totals load failed: %v", err)
	}
	c.mu.Lock()
	c.persistSince = time.Now().UTC()
	if found {
		c.hits += uint64(maxInt64(totals.Hits, 0))
		c.coalesced += uint64(maxInt64(totals.Coalesced, 0))
		c.misses += uint64(maxInt64(totals.Misses, 0))
		c.savedPromptTokens += uint64(maxInt64(totals.SavedPromptTokens, 0))
		c.savedCompletionTokens += uint64(maxInt64(totals.SavedCompletionTokens, 0))
		c.skippedPath += uint64(maxInt64(totals.SkippedPath, 0))
		c.skippedSampling += uint64(maxInt64(totals.SkippedSampling, 0))
		c.skippedNoStore += uint64(maxInt64(totals.SkippedNoStore, 0))
		c.skippedInvalid += uint64(maxInt64(totals.SkippedInvalid, 0))
		c.unstoredError += uint64(maxInt64(totals.UnstoredError, 0))
		c.unstoredStatus += uint64(maxInt64(totals.UnstoredStatus, 0))
		c.unstoredOverflow += uint64(maxInt64(totals.UnstoredOverflow, 0))
		c.unstoredCanceled += uint64(maxInt64(totals.UnstoredCanceled, 0))
		if !totals.Since.IsZero() {
			c.persistSince = totals.Since
		}
	}
	c.lastSaved = c.totalsLocked()
	c.mu.Unlock()

	stopCh := make(chan struct{})
	RegisterStopper(func() {
		close(stopCh)
		c.flushTotals()
	})
	go func() {
		ticker := time.NewTicker(responseCacheTotalsFlushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				c.flushTotals()
			case <-stopCh:
				return
			}
		}
	}()
}

// totalsLocked snapshots the counters in their persisted shape. Callers must
// hold c.mu.
func (c *responseCache) totalsLocked() store.ResponseCacheTotals {
	return store.ResponseCacheTotals{
		Hits:                  int64(c.hits),
		Coalesced:             int64(c.coalesced),
		Misses:                int64(c.misses),
		SavedPromptTokens:     int64(c.savedPromptTokens),
		SavedCompletionTokens: int64(c.savedCompletionTokens),
		SkippedPath:           int64(c.skippedPath),
		SkippedSampling:       int64(c.skippedSampling),
		SkippedNoStore:        int64(c.skippedNoStore),
		SkippedInvalid:        int64(c.skippedInvalid),
		UnstoredError:         int64(c.unstoredError),
		UnstoredStatus:        int64(c.unstoredStatus),
		UnstoredOverflow:      int64(c.unstoredOverflow),
		UnstoredCanceled:      int64(c.unstoredCanceled),
		Since:                 c.persistSince,
	}
}

func sameResponseCacheTotals(a, b store.ResponseCacheTotals) bool {
	return a.Hits == b.Hits &&
		a.Coalesced == b.Coalesced &&
		a.Misses == b.Misses &&
		a.SavedPromptTokens == b.SavedPromptTokens &&
		a.SavedCompletionTokens == b.SavedCompletionTokens &&
		a.SkippedPath == b.SkippedPath &&
		a.SkippedSampling == b.SkippedSampling &&
		a.SkippedNoStore == b.SkippedNoStore &&
		a.SkippedInvalid == b.SkippedInvalid &&
		a.UnstoredError == b.UnstoredError &&
		a.UnstoredStatus == b.UnstoredStatus &&
		a.UnstoredOverflow == b.UnstoredOverflow &&
		a.UnstoredCanceled == b.UnstoredCanceled &&
		a.Since.Equal(b.Since)
}

// flushTotals writes the counters back when they changed since the last flush.
func (c *responseCache) flushTotals() {
	c.flushMu.Lock()
	defer c.flushMu.Unlock()
	c.mu.Lock()
	sink := c.sink
	if sink == nil {
		c.mu.Unlock()
		return
	}
	totals := c.totalsLocked()
	unchanged := sameResponseCacheTotals(totals, c.lastSaved)
	c.mu.Unlock()
	if unchanged {
		return
	}
	if err := sink.SaveResponseCacheTotals(totals); err != nil {
		log.Printf("proxy: response cache totals save failed: %v", err)
		return
	}
	c.mu.Lock()
	c.lastSaved = totals
	c.mu.Unlock()
}

// inflightCall is one leader's in-progress upstream call that concurrent
// identical requests can wait on. done is closed once the call finishes (with
// entry set when a cacheable response was stored, nil otherwise).
type inflightCall struct {
	done  chan struct{}
	entry *responseCacheEntry
}

type responseCacheEntry struct {
	key         string
	status      int
	contentType string
	body        []byte
	storedAt    time.Time
	expiresAt   time.Time
	// promptTokens / completionTokens are parsed from the cached response's
	// usage block so a hit can credit the approximate tokens it saved.
	promptTokens     int
	completionTokens int
	// echo holds the small diagnostic headers the proxy attaches to a response
	// (dropped tools, adapted params). Storing them keeps a replay honest: a hit
	// whose body came from a request whose parameters were rewritten must still
	// say so, otherwise the caller sees a plain body with no explanation.
	echo map[string]string
}

// cachedEchoHeaders are the response headers worth carrying across a cache
// replay. They are internal, bounded, and describe how the gateway shaped the
// request/response; anything else is regenerated per request and must not be
// replayed from a stale entry.
var cachedEchoHeaders = []string{
	proxy.DroppedToolsEchoHeader,
	proxy.AdaptedParamsEchoHeader,
}

// collectEchoHeaders snapshots the replayable diagnostic headers of a response.
func collectEchoHeaders(header http.Header) map[string]string {
	var echo map[string]string
	for _, name := range cachedEchoHeaders {
		if value := header.Get(name); value != "" {
			if echo == nil {
				echo = make(map[string]string, len(cachedEchoHeaders))
			}
			echo[name] = value
		}
	}
	return echo
}

func newResponseCache(defaultTTL time.Duration, maxEntries int, maxBody int64) *responseCache {
	if maxEntries <= 0 {
		maxEntries = 256
	}
	if maxBody <= 0 {
		maxBody = 1 << 20
	}
	return &responseCache{
		entries:    make(map[string]*list.Element),
		order:      list.New(),
		inflight:   make(map[string]*inflightCall),
		maxEntries: maxEntries,
		maxBody:    maxBody,
		defaultTTL: defaultTTL,
		now:        time.Now,
		startedAt:  time.Now(),
	}
}

// begin claims the leader slot for key. It returns (call, true) to the first
// caller and (existing, false) to concurrent followers, which should wait on
// the returned call instead of calling upstream themselves.
func (c *responseCache) begin(key string) (*inflightCall, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if call, ok := c.inflight[key]; ok {
		return call, false
	}
	call := &inflightCall{done: make(chan struct{})}
	c.inflight[key] = call
	return call, true
}

// wait blocks until the leader finishes or ctx is done. It returns the stored
// entry when the leader produced one (nil/false when it failed or ctx ended).
func (c *responseCache) wait(ctx context.Context, call *inflightCall) (*responseCacheEntry, bool) {
	select {
	case <-call.done:
		return call.entry, call.entry != nil
	case <-ctx.Done():
		return nil, false
	}
}

// finish publishes the leader's result to waiting followers and releases the
// leader slot. entry may be nil when the leader failed or got an uncacheable
// response, in which case followers fall back to calling upstream themselves.
func (c *responseCache) finish(key string, call *inflightCall, entry *responseCacheEntry) {
	call.entry = entry
	close(call.done)
	c.mu.Lock()
	if cur, ok := c.inflight[key]; ok && cur == call {
		delete(c.inflight, key)
	}
	c.mu.Unlock()
}

// get returns a live entry and refreshes its LRU position. Expired entries are
// dropped on sight.
func (c *responseCache) get(key string) (*responseCacheEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	el, ok := c.entries[key]
	if !ok {
		return nil, false
	}
	entry := el.Value.(*responseCacheEntry)
	if !entry.expiresAt.After(c.now()) {
		c.removeLocked(el)
		c.evictedExpired++
		return nil, false
	}
	c.order.MoveToFront(el)
	return entry, true
}

// responseCacheSweepInterval bounds how often a put may sweep the whole LRU list.
// put runs on every cacheable successful response, so a full sweep per store would
// make a cache write O(entries) while holding the same mutex every get needs. A
// stale entry is invisible to get regardless (it checks expiresAt), so deferring
// the sweep only delays reclaiming its memory.
const responseCacheSweepInterval = 30 * time.Second

// responseCacheSweepBudget caps the extra sweep a put does when the cache is full
// and it needs room. Bundled with LRU eviction this reclaims dead entries without
// walking the list, so a full cache still costs a bounded amount per write.
const responseCacheSweepBudget = 64

// put stores a response body for ttl, evicting expired entries first and then
// the least-recently-used entry if the cache is at capacity. header supplies the
// diagnostic echo headers, which are replayed with the body.
func (c *responseCache) put(key string, status int, contentType string, body []byte, header http.Header, ttl time.Duration) {
	if ttl <= 0 || int64(len(body)) > c.maxBody {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if el, ok := c.entries[key]; ok {
		c.removeLocked(el)
		c.replaced++
	}
	if !now.Before(c.nextSweep) {
		c.sweepExpiredLocked(now, 0)
		c.nextSweep = now.Add(responseCacheSweepInterval)
	} else if c.order.Len() >= c.maxEntries {
		// Full and no cheap sweep due yet: reclaim at most a handful of dead
		// entries, then fall through to LRU eviction for the rest.
		c.sweepExpiredLocked(now, responseCacheSweepBudget)
	}
	for c.order.Len() >= c.maxEntries {
		back := c.order.Back()
		if back == nil {
			break
		}
		c.removeLocked(back)
		c.evictedCapacity++
	}
	entry := &responseCacheEntry{
		key:         key,
		status:      status,
		contentType: contentType,
		body:        append([]byte(nil), body...),
		storedAt:    now,
		expiresAt:   now.Add(ttl),
		echo:        collectEchoHeaders(header),
	}
	entry.promptTokens, entry.completionTokens = extractUsageTokens(body)
	c.entries[key] = c.order.PushFront(entry)
	c.stored++
	c.bytes += int64(len(entry.body))
}

// sweepExpiredLocked drops entries whose TTL has passed, walking from the least
// recently used end. budget 0 means "walk the whole list"; a positive budget stops
// after that many entries, which is what put uses when the cache is full but the
// next scheduled sweep is not due yet.
func (c *responseCache) sweepExpiredLocked(now time.Time, budget int) {
	visited := 0
	for el := c.order.Back(); el != nil; {
		prev := el.Prev()
		entry := el.Value.(*responseCacheEntry)
		visited++
		if !entry.expiresAt.After(now) {
			c.removeLocked(el)
			c.evictedExpired++
		}
		if budget > 0 && visited >= budget {
			break
		}
		el = prev
	}
	c.sweepVisits += uint64(visited)
}

func (c *responseCache) removeLocked(el *list.Element) {
	entry := el.Value.(*responseCacheEntry)
	delete(c.entries, entry.key)
	c.order.Remove(el)
	c.bytes -= int64(len(entry.body))
	if c.bytes < 0 {
		c.bytes = 0
	}
}

// clear drops every cached response and returns how many entries were removed.
func (c *responseCache) clear() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := len(c.entries)
	c.entries = make(map[string]*list.Element)
	c.order.Init()
	c.cleared += uint64(n)
	c.bytes = 0
	return n
}

// handleClearResponseCache is the admin hook that flushes the exact-match
// response cache (POST /admin/response-cache/clear), e.g. after changing
// upstreams or prices and not wanting to wait out the TTL.
func (h *RelayHandler) handleClearResponseCache(w http.ResponseWriter, r *http.Request) {
	if h.responseCache == nil {
		writeJSON(w, http.StatusOK, map[string]any{"enabled": false, "cleared": 0})
		return
	}
	cleared := h.responseCache.clear()
	writeJSON(w, http.StatusOK, map[string]any{"enabled": true, "cleared": cleared})
}

// InvalidateResponseCache drops every cached response after an admin write that
// can change what an upstream would answer (channel, route, member, connection
// or unify-batch edits). Cached entries are only valid for the routing that
// produced them and production keeps them for up to an hour, so an operator who
// just fixed a route would otherwise keep getting the old replies for identical
// requests. Lifetime counters are left untouched. Safe to call on a handler
// without a configured cache.
func (h *RelayHandler) InvalidateResponseCache() int {
	if h == nil || h.responseCache == nil {
		return 0
	}
	return h.responseCache.clear()
}

// recordHit credits one direct cache replay along with the token usage the
// cached response originally consumed.
func (c *responseCache) recordHit(promptTokens, completionTokens int) {
	c.mu.Lock()
	c.hits++
	if promptTokens > 0 {
		c.savedPromptTokens += uint64(promptTokens)
	}
	if completionTokens > 0 {
		c.savedCompletionTokens += uint64(completionTokens)
	}
	c.mu.Unlock()
}

// recordCoalesced credits one singleflight follower replay. It is tracked
// separately from hits so the console can tell a stored-cache hit from a
// concurrent request that simply rode along with an in-flight leader.
func (c *responseCache) recordCoalesced(promptTokens, completionTokens int) {
	c.mu.Lock()
	c.coalesced++
	if promptTokens > 0 {
		c.savedPromptTokens += uint64(promptTokens)
	}
	if completionTokens > 0 {
		c.savedCompletionTokens += uint64(completionTokens)
	}
	c.mu.Unlock()
}

// recordMiss counts one cache-eligible request that had to call upstream.
func (c *responseCache) recordMiss() {
	c.mu.Lock()
	c.misses++
	c.mu.Unlock()
}

// recordUnstored explains a cache-eligible miss whose response was not stored,
// so entries staying below misses is attributable instead of a mystery. The
// reasons mirror the store branch in relay.go: "error" (upstream error or a
// failed delivery), "status" (non-2xx response), "overflow" (body over the
// capture cap) and "canceled" (client went away mid-stream).
func (c *responseCache) recordUnstored(reason string) {
	if c == nil || reason == "" {
		return
	}
	c.mu.Lock()
	switch reason {
	case "error":
		c.unstoredError++
	case "status":
		c.unstoredStatus++
	case "overflow":
		c.unstoredOverflow++
	case "canceled":
		c.unstoredCanceled++
	case "incomplete":
		c.unstoredIncomplete++
	}
	c.mu.Unlock()
}

// recordSkip counts a request that bypassed the cache, grouped by reason
// (see responseCacheDecision). Empty or unknown reasons are ignored.
func (c *responseCache) recordSkip(reason string) {
	if c == nil || reason == "" {
		return
	}
	c.mu.Lock()
	switch reason {
	case "path":
		c.skippedPath++
	case "sampling":
		c.skippedSampling++
	case "no_store":
		c.skippedNoStore++
	case "invalid":
		c.skippedInvalid++
	}
	c.mu.Unlock()
}

// responseCacheStats is the JSON payload for the admin stats endpoint.
type responseCacheStats struct {
	Enabled               bool    `json:"enabled"`
	Entries               int     `json:"entries"`
	MaxEntries            int     `json:"max_entries"`
	Hits                  uint64  `json:"hits"`
	Coalesced             uint64  `json:"coalesced"`
	Misses                uint64  `json:"misses"`
	HitRate               float64 `json:"hit_rate"`
	SavedPromptTokens     uint64  `json:"saved_prompt_tokens"`
	SavedCompletionTokens uint64  `json:"saved_completion_tokens"`
	SavedTotalTokens      uint64  `json:"saved_total_tokens"`
	AllowSampling         bool    `json:"allow_sampling"`
	StartedAt             string  `json:"started_at,omitempty"`
	Since                 string  `json:"since,omitempty"`
	SkippedPath           uint64  `json:"skipped_path"`
	SkippedSampling       uint64  `json:"skipped_sampling"`
	SkippedNoStore        uint64  `json:"skipped_no_store"`
	SkippedInvalid        uint64  `json:"skipped_invalid"`
	SkippedTotal          uint64  `json:"skipped_total"`
	UnstoredError         uint64  `json:"unstored_error"`
	UnstoredStatus        uint64  `json:"unstored_status"`
	UnstoredOverflow      uint64  `json:"unstored_overflow"`
	UnstoredCanceled      uint64  `json:"unstored_canceled"`
	UnstoredIncomplete    uint64  `json:"unstored_incomplete"`
	UnstoredTotal         uint64  `json:"unstored_total"`
	// Entry lifecycle counters for the current process generation. They let an
	// operator reconcile "misses far exceed entries" against churn instead of
	// guessing: stored - replaced - evicted_expired - evicted_capacity -
	// cleared == entries always holds within one process lifetime.
	Stored          uint64 `json:"stored"`
	Replaced        uint64 `json:"replaced"`
	EvictedExpired  uint64 `json:"evicted_expired"`
	EvictedCapacity uint64 `json:"evicted_capacity"`
	EvictedTotal    uint64 `json:"evicted_total"`
	Cleared         uint64 `json:"cleared"`
	// Memory footprint of the live entries and the per-entry body cap that
	// bounds it (entries × max_body_bytes is the worst case).
	Bytes        int64 `json:"bytes"`
	MaxBodyBytes int64 `json:"max_body_bytes"`
}

func (c *responseCache) snapshot() responseCacheStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	// put only sweeps on an interval now, so drop dead entries here to keep the
	// reported entry count live rather than "live plus not yet reclaimed". This
	// runs on an admin request, where a full walk is affordable.
	c.sweepExpiredLocked(c.now(), 0)
	var hitRate float64
	if total := c.hits + c.misses; total > 0 {
		hitRate = float64(c.hits) / float64(total)
	}
	started := ""
	if !c.startedAt.IsZero() {
		started = c.startedAt.UTC().Format(time.RFC3339)
	}
	since := ""
	if !c.persistSince.IsZero() {
		since = c.persistSince.UTC().Format(time.RFC3339)
	}
	return responseCacheStats{
		Enabled:               true,
		Entries:               len(c.entries),
		MaxEntries:            c.maxEntries,
		Hits:                  c.hits,
		Coalesced:             c.coalesced,
		Misses:                c.misses,
		HitRate:               hitRate,
		SavedPromptTokens:     c.savedPromptTokens,
		SavedCompletionTokens: c.savedCompletionTokens,
		SavedTotalTokens:      c.savedPromptTokens + c.savedCompletionTokens,
		AllowSampling:         c.allowSampling,
		StartedAt:             started,
		Since:                 since,
		SkippedPath:           c.skippedPath,
		SkippedSampling:       c.skippedSampling,
		SkippedNoStore:        c.skippedNoStore,
		SkippedInvalid:        c.skippedInvalid,
		SkippedTotal:          c.skippedPath + c.skippedSampling + c.skippedNoStore + c.skippedInvalid,
		UnstoredError:         c.unstoredError,
		UnstoredStatus:        c.unstoredStatus,
		UnstoredOverflow:      c.unstoredOverflow,
		UnstoredCanceled:      c.unstoredCanceled,
		UnstoredIncomplete:    c.unstoredIncomplete,
		UnstoredTotal:         c.unstoredError + c.unstoredStatus + c.unstoredOverflow + c.unstoredCanceled + c.unstoredIncomplete,
		Stored:                c.stored,
		Replaced:              c.replaced,
		EvictedExpired:        c.evictedExpired,
		EvictedCapacity:       c.evictedCapacity,
		EvictedTotal:          c.evictedExpired + c.evictedCapacity,
		Cleared:               c.cleared,
		Bytes:                 c.bytes,
		MaxBodyBytes:          c.maxBody,
	}
}

// handleResponseCacheStats is the read-only admin surface (GET
// /admin/response-cache/stats) that feeds the console's cache card: hit rate,
// live entry count, and an estimate of tokens saved by replaying from memory.
func (h *RelayHandler) handleResponseCacheStats(w http.ResponseWriter, r *http.Request) {
	if h.responseCache == nil {
		writeJSON(w, http.StatusOK, responseCacheStats{Enabled: false})
		return
	}
	writeJSON(w, http.StatusOK, h.responseCache.snapshot())
}

type usageTokenProbe struct {
	PromptTokens     int `json:"prompt_tokens"`
	CompletionTokens int `json:"completion_tokens"`
	InputTokens      int `json:"input_tokens"`
	OutputTokens     int `json:"output_tokens"`
}

func (u usageTokenProbe) prompt() int {
	if u.PromptTokens > 0 {
		return u.PromptTokens
	}
	return u.InputTokens
}

func (u usageTokenProbe) completion() int {
	if u.CompletionTokens > 0 {
		return u.CompletionTokens
	}
	return u.OutputTokens
}

// extractUsageTokens pulls prompt/completion token counts out of a cached
// response body. It understands the OpenAI chat/embeddings shape
// (prompt_tokens/completion_tokens), the responses/messages shape
// (input_tokens/output_tokens), and SSE streams where usage arrives in a
// `data: {...}` event (OpenAI's final usage chunk, Anthropic's message_start
// and message_delta, or the Responses API's response.completed event). Missing
// fields come back as 0, which the hit counter treats as "no saving to credit".
func extractUsageTokens(body []byte) (prompt, completion int) {
	absorb := func(probe usageTokenProbe) {
		if p := probe.prompt(); p > prompt {
			prompt = p
		}
		if c := probe.completion(); c > completion {
			completion = c
		}
	}
	// Non-streaming JSON: {"usage": {...}} or Anthropic {"message":{"usage":{...}}}.
	var single struct {
		Usage   *usageTokenProbe `json:"usage"`
		Message *struct {
			Usage *usageTokenProbe `json:"usage"`
		} `json:"message"`
		Response *struct {
			Usage *usageTokenProbe `json:"usage"`
		} `json:"response"`
	}
	if err := json.Unmarshal(body, &single); err == nil {
		if single.Usage != nil {
			absorb(*single.Usage)
		}
		if single.Message != nil && single.Message.Usage != nil {
			absorb(*single.Message.Usage)
		}
		if single.Response != nil && single.Response.Usage != nil {
			absorb(*single.Response.Usage)
		}
		if prompt > 0 || completion > 0 {
			return prompt, completion
		}
	}
	// SSE: scan data: lines and take the latest/max usage across events.
	for _, rawLine := range bytes.Split(body, []byte("\n")) {
		line := bytes.TrimSpace(rawLine)
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		payload := bytes.TrimSpace(line[len("data:"):])
		if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
			continue
		}
		var event struct {
			Usage   *usageTokenProbe `json:"usage"`
			Message *struct {
				Usage *usageTokenProbe `json:"usage"`
			} `json:"message"`
			Response *struct {
				Usage *usageTokenProbe `json:"usage"`
			} `json:"response"`
		}
		if err := json.Unmarshal(payload, &event); err != nil {
			continue
		}
		if event.Usage != nil {
			absorb(*event.Usage)
		}
		if event.Message != nil && event.Message.Usage != nil {
			absorb(*event.Message.Usage)
		}
		if event.Response != nil && event.Response.Usage != nil {
			absorb(*event.Response.Usage)
		}
	}
	return prompt, completion
}

// responseCacheKey is the exact-match cache key: the relay surface plus the
// request body, hashed. The model name lives inside the body already, so a
// model change produces a different key by construction.
// responseCacheKey identifies a cached answer by request surface and body. The
// body alone does not carry the downstream key's authorization context (its
// model allow/deny policy and route group), so the caller folds that in via
// scope — without it a restricted key could replay a cached answer for a model
// it is not allowed to use. scope is "" only for callers with no such context.
func responseCacheKey(openAIPath string, body []byte, scope string) string {
	sum := sha256.New()
	sum.Write([]byte(openAIPath))
	sum.Write([]byte{0})
	sum.Write([]byte(scope))
	sum.Write([]byte{0})
	sum.Write(body)
	return hex.EncodeToString(sum.Sum(nil))
}

// responseCacheScope renders the authorization context that decides whether a
// cached response may be replayed to a request: the downstream key, its route
// group, and its model allow/deny lists. Two keys therefore never share a cache
// entry, and editing a key's model policy invalidates its own old entries.
func responseCacheScope(keyID int64, routeGroup string, allowed, denied []string) string {
	var b strings.Builder
	b.WriteString("k=")
	b.WriteString(strconv.FormatInt(keyID, 10))
	b.WriteString("\x00g=")
	b.WriteString(routeGroup)
	b.WriteString("\x00a=")
	b.WriteString(strings.Join(allowed, "\x00"))
	b.WriteString("\x00d=")
	b.WriteString(strings.Join(denied, "\x00"))
	return b.String()
}

// responseCacheTTL decides whether this request may use the cache and for how
// long. It returns 0 for "do not cache". Callers should treat 0 as bypass.
//
// Both buffered JSON and SSE streaming responses are eligible: a streaming
// response is teed into the capture buffer while it flows to the client and
// stored as raw SSE bytes only once the stream completes cleanly. Non-2xx,
// interrupted streams and oversized bodies are never stored.
//
// X-Meta-Cache-Control overrides the deployment default per request:
//
//	<seconds>  opt in for that many seconds (even when the default is 0)
//	no-store   bypass the cache entirely (never read, never write)
//
// responseCacheMaxControlTTL bounds the X-Meta-Cache-Control seconds value.
const responseCacheMaxControlTTL = 30 * 24 * time.Hour

func responseCacheTTL(header http.Header, openAIPath string, body []byte, defaultTTL time.Duration) time.Duration {
	ttl, _ := responseCacheDecision(header, openAIPath, body, defaultTTL, false)
	return ttl
}

// Skip reasons reported by responseCacheDecision and aggregated in stats.
const (
	responseCacheSkipPath     = "path"
	responseCacheSkipSampling = "sampling"
	responseCacheSkipNoStore  = "no_store"
	responseCacheSkipInvalid  = "invalid"
)

// responseCacheDecision decides whether this request may use the cache and for
// how long. It returns 0 plus a skip reason for "do not cache": path (relay
// surface is not cacheable), sampling (temperature > 0, top_p in (0,1) or
// top_k > 0 unless allowSampling),
// invalid (unparseable body or bad X-Meta-Cache-Control value) or no_store
// (explicit X-Meta-Cache-Control: no-store/no-cache). An empty reason with a
// zero TTL means the deployment default itself is off and the request opted
// out of nothing.
func responseCacheDecision(header http.Header, openAIPath string, body []byte, defaultTTL time.Duration, allowSampling bool) (time.Duration, string) {
	switch openAIPath {
	case "chat/completions", "completions", "embeddings", "responses", "messages":
	default:
		return 0, responseCacheSkipPath
	}
	sampling, parsed := requestSampling(body)
	if !parsed {
		return 0, responseCacheSkipInvalid
	}
	if sampling && !allowSampling {
		return 0, responseCacheSkipSampling
	}
	control := strings.ToLower(strings.TrimSpace(header.Get("X-Meta-Cache-Control")))
	switch control {
	case "":
		return defaultTTL, ""
	case "no-store", "no-cache":
		return 0, responseCacheSkipNoStore
	}
	seconds, err := strconv.Atoi(control)
	if err != nil || seconds <= 0 {
		return 0, responseCacheSkipInvalid
	}
	// Cap a client-supplied TTL: a typo like 999999999 would otherwise pin an
	// entry for decades (and overflow the Duration for values past ~292 years).
	if seconds > int(responseCacheMaxControlTTL/time.Second) {
		seconds = int(responseCacheMaxControlTTL / time.Second)
	}
	return time.Duration(seconds) * time.Second, ""
}

// requestSampling parses the top-level sampling knobs (temperature > 0, top_p
// strictly between 0 and 1, top_k > 0) and reports whether the body was valid
// JSON. A request that samples through top_p/top_k without a temperature is
// still non-deterministic, so with allowSampling=false it must skip the cache
// instead of replaying one sampled answer for the whole TTL. An unparseable
// body reports (true, false) so callers treat it as uncacheable without
// claiming it asked for sampling.
func requestSampling(body []byte) (sampling bool, parsed bool) {
	var probe struct {
		Temperature *float64 `json:"temperature"`
		TopP        *float64 `json:"top_p"`
		TopK        *float64 `json:"top_k"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return true, false
	}
	if probe.Temperature != nil && *probe.Temperature > 0 {
		return true, true
	}
	if probe.TopP != nil && *probe.TopP > 0 && *probe.TopP < 1 {
		return true, true
	}
	if probe.TopK != nil && *probe.TopK > 0 {
		return true, true
	}
	return false, true
}

// cacheCaptureWriter buffers the response body while it streams through to the
// client, up to limit bytes. Once the limit is crossed it stops capturing and
// lets the bytes flow on; the response is simply not cached.
type cacheCaptureWriter struct {
	http.ResponseWriter
	limit    int64
	status   int
	buf      bytes.Buffer
	overflow bool
}

func (w *cacheCaptureWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

func (w *cacheCaptureWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	if !w.overflow {
		if int64(w.buf.Len()+len(data)) > w.limit {
			w.overflow = true
			w.buf.Reset()
		} else {
			w.buf.Write(data)
		}
	}
	return w.ResponseWriter.Write(data)
}

func (w *cacheCaptureWriter) Flush() {
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

func (w *cacheCaptureWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// replayCachedResponse writes a stored entry to the client and books it as a
// zero-token cached response. It is shared by the plain cache-hit path
// (coalesced=false, X-Meta-Cache: HIT plus age) and by singleflight followers
// that waited on a leader's call (coalesced=true, X-Meta-Cache: COALESCED
// without age, counted under coalesced rather than hits).
func (h *RelayHandler) replayCachedResponse(w http.ResponseWriter, req proxy.Request, entry *responseCacheEntry, coalesced bool) {
	if coalesced {
		w.Header().Set("X-Meta-Cache", "COALESCED")
	} else {
		w.Header().Set("X-Meta-Cache", "HIT")
		w.Header().Set("X-Meta-Cache-Age", strconv.Itoa(int(time.Since(entry.storedAt).Seconds())))
	}
	if entry.contentType != "" {
		w.Header().Set("Content-Type", entry.contentType)
	}
	// Replay the diagnostic headers stored with the body: a hit must not silently
	// drop the fact that the request's parameters were rewritten.
	for name, value := range entry.echo {
		w.Header().Set(name, value)
	}
	w.WriteHeader(entry.status)
	_, _ = w.Write(entry.body)
	if coalesced {
		h.recordCacheResult("coalesced")
		if h.responseCache != nil {
			h.responseCache.recordCoalesced(entry.promptTokens, entry.completionTokens)
		}
	} else {
		h.recordCacheResult("hit")
		if h.responseCache != nil {
			h.responseCache.recordHit(entry.promptTokens, entry.completionTokens)
		}
	}
	h.recordCachedUsage(req, entry.status, coalesced)
}

// recordCachedUsage books a cache replay as a zero-token, zero-cost usage row
// marked billing_status="cached". The request shows up in the ledger (so the
// dashboard still counts it) but is never charged, since upstream was not
// called. A failure here must not break the replay the client already got.
// coalesced marks the proxy log row as a singleflight follower rather than a
// stored-cache hit.
func (h *RelayHandler) recordCachedUsage(req proxy.Request, status int, coalesced bool) {
	if h == nil || h.db == nil {
		return
	}
	rec := &domain.UsageRecord{
		UserID:          req.UserID,
		RequestID:       req.RequestID,
		DownstreamKeyID: req.DownstreamKeyID,
		Model:           req.Model,
		Path:            req.OpenAIPath,
		Stream:          req.Stream,
		Status:          status,
		BillingStatus:   "cached",
	}
	if err := h.db.RecordRelayUsage(rec, req.DownstreamKeyID); err != nil {
		log.Printf("httpapi: record cached usage request_id=%s: %v", req.RequestID, err)
	}
	// Also write a proxy log row so the replay is visible in the request log,
	// error statistics and session list instead of vanishing from them.
	if h.db.ProxyLog != nil {
		entry := &domain.ProxyLog{
			RequestID:         req.RequestID,
			Model:             req.Model,
			Status:            status,
			Attempt:           1,
			Path:              req.OpenAIPath,
			Stream:            req.Stream,
			SessionKey:        req.SessionKey,
			DownstreamKeyID:   req.DownstreamKeyID,
			CompletionOutcome: "ok",
			CacheHit:          !coalesced,
			Coalesced:         coalesced,
		}
		if _, err := h.db.ProxyLog.Insert(entry); err != nil {
			log.Printf("httpapi: record cached proxy log request_id=%s: %v", req.RequestID, err)
		}
	}
}
