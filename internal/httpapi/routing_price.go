package httpapi

import (
	"strconv"
	"sync"
	"time"

	"github.com/lan/meta-gateway/internal/store"
)

// routingPriceProvider memoizes per-member, per-model per-1k prices for
// routing_mode=cost. ResolveBillingLayer walks the billing rules table and then
// the model metadata, so it cannot be called once per candidate per request; a
// minute of staleness is invisible next to what a price change means anyway.
//
// Tiers and time-of-day windows are ignored on purpose: cost routing answers
// "which member is cheaper for this shape of request", and a tier boundary
// rarely flips the ranking between two members of the same route.
type routingPriceProvider struct {
	db    *store.DB
	mu    sync.Mutex
	cache map[string]routingPriceEntry
	ttl   time.Duration
}

type routingPriceEntry struct {
	prompt     float64
	completion float64
	found      bool
	expires    time.Time
}

// maxRoutingPriceEntries bounds the memo. Keys are (member, model) pairs, so a
// large install can reach thousands; clearing wholesale on overflow is cheaper
// than tracking LRU order for a value we recompute in one query anyway.
const maxRoutingPriceEntries = 4096

func newRoutingPriceProvider(db *store.DB) *routingPriceProvider {
	return &routingPriceProvider{db: db, cache: map[string]routingPriceEntry{}, ttl: time.Minute}
}

// price implements routing.PriceProvider.
func (p *routingPriceProvider) price(memberID int64, upstreamModel string) (float64, float64, bool) {
	if p == nil || p.db == nil || upstreamModel == "" {
		return 0, 0, false
	}
	key := strconv.FormatInt(memberID, 10) + "|" + upstreamModel
	p.mu.Lock()
	entry, cached := p.cache[key]
	p.mu.Unlock()
	if cached && time.Now().Before(entry.expires) {
		return entry.prompt, entry.completion, entry.found
	}
	layer, priced, err := p.db.ResolveBillingLayer(upstreamModel, upstreamModel, memberID)
	entry = routingPriceEntry{expires: time.Now().Add(p.ttl)}
	if err == nil && priced {
		entry.prompt = layer.Prompt
		entry.completion = layer.Completion
		entry.found = entry.prompt > 0 || entry.completion > 0
	}
	p.mu.Lock()
	if len(p.cache) >= maxRoutingPriceEntries {
		p.cache = map[string]routingPriceEntry{}
	}
	p.cache[key] = entry
	p.mu.Unlock()
	return entry.prompt, entry.completion, entry.found
}
