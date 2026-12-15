package httpapi

import (
	"bytes"
	"container/list"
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
//   - only requests that ask for deterministic output (temperature absent or 0);
//   - only the text surfaces (chat/completions/completions/embeddings/
//     responses/messages), never images/audio or count_tokens;
//   - opted in per request with X-Meta-Cache-Control: <seconds>, or globally
//     via RELAY_RESPONSE_CACHE_SECONDS (0 = off by default).
type responseCache struct {
	mu         sync.Mutex
	entries    map[string]*list.Element
	order      *list.List
	maxEntries int
	maxBody    int64
	defaultTTL time.Duration
	now        func() time.Time
}

type responseCacheEntry struct {
	key         string
	status      int
	contentType string
	body        []byte
	storedAt    time.Time
	expiresAt   time.Time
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
		maxEntries: maxEntries,
		maxBody:    maxBody,
		defaultTTL: defaultTTL,
		now:        time.Now,
	}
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
		return nil, false
	}
	c.order.MoveToFront(el)
	return entry, true
}

// put stores a response body for ttl, evicting expired entries first and then
// the least-recently-used entry if the cache is at capacity.
func (c *responseCache) put(key string, status int, contentType string, body []byte, ttl time.Duration) {
	if ttl <= 0 || int64(len(body)) > c.maxBody {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	if el, ok := c.entries[key]; ok {
		c.removeLocked(el)
	}
	for el := c.order.Back(); el != nil; {
		prev := el.Prev()
		entry := el.Value.(*responseCacheEntry)
		if !entry.expiresAt.After(now) {
			c.removeLocked(el)
		}
		el = prev
	}
	for c.order.Len() >= c.maxEntries {
		back := c.order.Back()
		if back == nil {
			break
		}
		c.removeLocked(back)
	}
	entry := &responseCacheEntry{
		key:         key,
		status:      status,
		contentType: contentType,
		body:        append([]byte(nil), body...),
		storedAt:    now,
		expiresAt:   now.Add(ttl),
	}
	c.entries[key] = c.order.PushFront(entry)
}

func (c *responseCache) removeLocked(el *list.Element) {
	entry := el.Value.(*responseCacheEntry)
	delete(c.entries, entry.key)
	c.order.Remove(el)
}

// responseCacheKey is the exact-match cache key: the relay surface plus the
// request body, hashed. The model name lives inside the body already, so a
// model change produces a different key by construction.
func responseCacheKey(openAIPath string, body []byte) string {
	sum := sha256.New()
	sum.Write([]byte(openAIPath))
	sum.Write([]byte{0})
	sum.Write(body)
	return hex.EncodeToString(sum.Sum(nil))
}

// responseCacheTTL decides whether this request may use the cache and for how
// long. It returns 0 for "do not cache". Callers should treat 0 as bypass.
//
// X-Meta-Cache-Control overrides the deployment default per request:
//
//	<seconds>  opt in for that many seconds (even when the default is 0)
//	no-store   bypass the cache entirely (never read, never write)
func responseCacheTTL(header http.Header, openAIPath string, body []byte, stream bool, defaultTTL time.Duration) time.Duration {
	if stream {
		return 0
	}
	switch openAIPath {
	case "chat/completions", "completions", "embeddings", "responses", "messages":
	default:
		return 0
	}
	if requestHasSampling(body) {
		return 0
	}
	control := strings.ToLower(strings.TrimSpace(header.Get("X-Meta-Cache-Control")))
	switch control {
	case "":
		return defaultTTL
	case "no-store", "no-cache":
		return 0
	}
	seconds, err := strconv.Atoi(control)
	if err != nil || seconds <= 0 {
		return 0
	}
	return time.Duration(seconds) * time.Second
}

// requestHasSampling reports whether the request asks for non-deterministic
// sampling (temperature > 0). Absent or zero temperature is deterministic
// enough for an exact-match replay; an unparseable body is never cacheable.
func requestHasSampling(body []byte) bool {
	var probe struct {
		Temperature *float64 `json:"temperature"`
	}
	if err := json.Unmarshal(body, &probe); err != nil {
		return true
	}
	return probe.Temperature != nil && *probe.Temperature > 0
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

// recordCachedUsage books a cache hit as a zero-token, zero-cost usage row
// marked billing_status="cached". The request shows up in the ledger (so the
// dashboard still counts it) but is never charged, since upstream was not
// called. A failure here must not break the replay the client already got.
func (h *RelayHandler) recordCachedUsage(req proxy.Request, status int) {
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
}
