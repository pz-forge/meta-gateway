package store

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/lan/meta-gateway/internal/domain"
)

// BillingSnapshot is a consistent, preloaded view of everything
// ResolveBillingLayer reads: billing rules, legacy member prices and model
// metadata. Bulk callers (the site probe report resolves pricing for every
// route member on each request) can resolve hundreds of members with three
// queries instead of six per member.
type BillingSnapshot struct {
	rules   map[string]*domain.BillingRule
	models  map[string]*domain.ModelMetadata
	members map[int64]memberPriceEntry
}

type memberPriceEntry struct {
	layer domain.PriceLayer
	found bool
	err   error
}

// LoadBillingSnapshot reads all pricing inputs once. It follows the same
// semantics as the single-key readers, including returning a rule payload
// parse error instead of silently ignoring it.
func (db *DB) LoadBillingSnapshot() (*BillingSnapshot, error) {
	s := &BillingSnapshot{
		rules:   make(map[string]*domain.BillingRule),
		models:  make(map[string]*domain.ModelMetadata),
		members: make(map[int64]memberPriceEntry),
	}

	rows, err := db.Query(`SELECT scope, scope_key, payload, revision, updated_at FROM billing_rules`)
	if err != nil {
		return nil, fmt.Errorf("billing snapshot rules: %w", err)
	}
	for rows.Next() {
		var scope, key, raw, at string
		var rev int64
		if err := rows.Scan(&scope, &key, &raw, &rev, &at); err != nil {
			rows.Close()
			return nil, fmt.Errorf("billing snapshot rule scan: %w", err)
		}
		var r domain.BillingRule
		if err := json.Unmarshal([]byte(raw), &r); err != nil {
			rows.Close()
			return nil, err
		}
		r.Revision = rev
		r.UpdatedAt = at
		s.rules[ruleKey(scope, key)] = &r
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("billing snapshot rules rows: %w", err)
	}
	rows.Close()

	models, err := db.ModelMetadata.List()
	if err != nil {
		return nil, err
	}
	for i := range models {
		m := models[i]
		s.models[strings.TrimSpace(m.ModelName)] = &m
	}

	prows, err := db.Query(`SELECT id, price_prompt_per_1k, price_completion_per_1k, price_cache_per_1k, price_per_request, price_tiers, price_schedule FROM route_members`)
	if err != nil {
		return nil, fmt.Errorf("billing snapshot member prices: %w", err)
	}
	for prows.Next() {
		var id int64
		var layer domain.PriceLayer
		var tiers, schedule string
		if err := prows.Scan(&id, &layer.Prompt, &layer.Completion, &layer.Cache, &layer.PerRequest, &tiers, &schedule); err != nil {
			prows.Close()
			return nil, fmt.Errorf("billing snapshot member price scan: %w", err)
		}
		resolved, err := domain.ResolvePriceLayer(layer.Prompt, layer.Completion, layer.Cache, layer.PerRequest, tiers, schedule)
		entry := memberPriceEntry{layer: resolved, found: true}
		if err != nil {
			// Match MemberPricing: surface the parse error only when this member
			// is actually resolved, not for every caller.
			entry.err = err
		}
		s.members[id] = entry
	}
	if err := prows.Err(); err != nil {
		prows.Close()
		return nil, fmt.Errorf("billing snapshot member prices rows: %w", err)
	}
	prows.Close()

	return s, nil
}

func ruleKey(scope, key string) string { return scope + "\x00" + key }

// Resolve mirrors DB.ResolveBillingLayer using the preloaded snapshot.
func (s *BillingSnapshot) Resolve(model, upstream string, memberID int64) (domain.PriceLayer, bool, error) {
	if memberID > 0 {
		key := strconv.FormatInt(memberID, 10)
		r := s.rules[ruleKey("member", key)]
		if r != nil {
			if r.State != "inherit" {
				return r.Layer("member", key), true, nil
			}
		} else if entry, ok := s.members[memberID]; ok && entry.found {
			if entry.err != nil {
				return entry.layer, false, entry.err
			}
			l := entry.layer
			if l.Priced() {
				l.State = "legacy"
				l.Owner = "member:" + key
				l.Source = "legacy"
				return l, true, nil
			}
		}
	}
	for i, name := range []string{model, upstream} {
		if name == "" || i == 1 && name == model {
			continue
		}
		r := s.rules[ruleKey("model", name)]
		if r != nil {
			if r.State != "inherit" {
				return r.Layer("model", name), true, nil
			}
			continue
		}
		m := s.models[strings.TrimSpace(name)]
		if m == nil {
			continue
		}
		l, err := domain.ResolvePriceLayer(m.PricePromptPer1k, m.PriceCompletionPer1k, m.PriceCachePer1k, m.PricePerRequest, m.PriceTiers, m.PriceSchedule)
		if err != nil {
			return l, false, err
		}
		if l.Priced() {
			l.State = "legacy"
			l.Owner = "model:" + name
			l.Source = "legacy"
			return l, true, nil
		}
	}
	return domain.PriceLayer{}, false, nil
}
