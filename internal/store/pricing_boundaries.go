package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

var ErrPriceConflict = errors.New("pricing changed; reload the rule before saving")

func readBillingRule(ex sqlExecutor, scope, key string) (*domain.BillingRule, error) {
	var raw string
	var rev int64
	var at string
	err := ex.QueryRow("SELECT payload,revision,updated_at FROM billing_rules WHERE scope=? AND scope_key=?", scope, key).Scan(&raw, &rev, &at)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var r domain.BillingRule
	if err = json.Unmarshal([]byte(raw), &r); err != nil {
		return nil, err
	}
	r.Revision = rev
	r.UpdatedAt = at
	return &r, nil
}

// PruneExpiredPriceQuotes deletes quote observations whose expires_at is in
// the past. Quotes referenced by a billing rule are kept because the rule's
// evidence still points at them. Rows with an empty or unparsable expires_at
// are left alone.
func (db *DB) PruneExpiredPriceQuotes(now time.Time) (int64, error) {
	res, err := db.Exec(`DELETE FROM price_quotes
		WHERE id IN (
			SELECT q.id FROM price_quotes q
			WHERE q.expires_at <> ''
			  AND julianday(q.expires_at) IS NOT NULL
			  AND julianday(q.expires_at) < julianday(?)
			  AND q.id NOT IN (SELECT COALESCE(json_extract(payload,'$.quote_id'),0) FROM billing_rules)
		)`, now.UTC().Format(time.RFC3339Nano))
	if err != nil {
		return 0, fmt.Errorf("price quotes: prune expired: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("price quotes: prune expired rows: %w", err)
	}
	return n, nil
}

func (db *DB) BillingRule(scope, key string) (*domain.BillingRule, error) {
	return readBillingRule(db.DB, scope, key)
}

// SaveBillingRule compares the version in the same write transaction. A missing
// rule has revision 0. No legacy column is cleared or rewritten.
func (db *DB) SaveBillingRule(scope, key string, r domain.BillingRule, expected int64) (*domain.BillingRule, error) {
	if scope != "model" && scope != "member" {
		return nil, fmt.Errorf("invalid rule scope")
	}
	if key == "" || len(key) > 512 {
		return nil, fmt.Errorf("invalid rule key")
	}
	if err := r.Validate(); err != nil {
		return nil, err
	}
	tx, err := db.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	// Acquire SQLite's writer reservation before read/check/write. Concurrent
	// edits serialize here rather than upgrading a stale deferred read snapshot.
	if _, err = tx.Exec("UPDATE billing_rules SET revision=revision WHERE scope=? AND scope_key=?", scope, key); err != nil {
		return nil, err
	}
	if r.QuoteID > 0 {
		quote, quoteErr := readPriceQuote(tx, r.QuoteID)
		if quoteErr != nil || quote == nil {
			return nil, fmt.Errorf("quote missing")
		}
		if err = quoteCopyable(*quote); err != nil {
			return nil, err
		}
		if _, err = quoteConversion(*quote, r.USDPerUnit); err != nil {
			return nil, err
		}
		if err = validateQuoteTarget(tx, scope, key, *quote); err != nil {
			return nil, err
		}
	}
	if scope == "member" {
		var id int64
		if err = tx.QueryRow("SELECT id FROM route_members WHERE id=?", key).Scan(&id); err != nil {
			return nil, fmt.Errorf("member missing")
		}
	}
	old, err := readBillingRule(tx, scope, key)
	if err != nil {
		return nil, err
	}
	rev := int64(0)
	if old != nil {
		rev = old.Revision
	}
	if expected != rev {
		return nil, ErrPriceConflict
	}
	r.Revision = rev + 1
	r.UpdatedAt = time.Now().UTC().Format(time.RFC3339Nano)
	raw, err := json.Marshal(r)
	if err != nil {
		return nil, err
	}
	if rev == 0 {
		_, err = tx.Exec("INSERT INTO billing_rules(scope,scope_key,revision,payload,updated_at) VALUES(?,?,?,?,?)", scope, key, r.Revision, string(raw), r.UpdatedAt)
	} else {
		var res sql.Result
		res, err = tx.Exec("UPDATE billing_rules SET revision=?,payload=?,updated_at=? WHERE scope=? AND scope_key=? AND revision=?", r.Revision, string(raw), r.UpdatedAt, scope, key, rev)
		if err == nil {
			var n int64
			n, err = res.RowsAffected()
			if err == nil && n != 1 {
				err = ErrPriceConflict
			}
		}
	}
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return &r, nil
}

func savePriceQuote(ex sqlExecutor, q domain.PriceQuoteSnapshot) (int64, error) {
	if q.ScopeKey == "" || len(q.ScopeKey) > 1024 || q.Model == "" || len(q.Model) > 512 || len(q.Raw) > 8192 {
		return 0, fmt.Errorf("invalid quote identity")
	}
	if q.Purpose != "reference" && q.Purpose != "upstream" {
		return 0, fmt.Errorf("invalid quote purpose")
	}
	if q.ObservedAt == "" {
		q.ObservedAt = time.Now().UTC().Format(time.RFC3339Nano)
	}
	q.ID = 0
	raw, err := json.Marshal(q)
	if err != nil {
		return 0, err
	}
	res, err := ex.Exec("INSERT INTO price_quotes(scope_key,source,purpose,model,site_id,account_id,upstream_group,observed_at,expires_at,payload) VALUES(?,?,?,?,?,?,?,?,?,?)", q.ScopeKey, q.Source, q.Purpose, q.Model, q.SiteID, q.AccountID, q.UpstreamGroup, q.ObservedAt, q.ExpiresAt, string(raw))
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}
func (db *DB) SavePriceQuote(q domain.PriceQuoteSnapshot) (int64, error) {
	if err := q.Validate(); err != nil {
		return 0, err
	}
	tx, err := db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	id, err := savePriceQuote(tx, q)
	if err != nil {
		return 0, err
	}
	// Bound observation history without deleting quotes referenced by a rule.
	_, err = tx.Exec(`DELETE FROM price_quotes WHERE scope_key=? AND id NOT IN (SELECT id FROM price_quotes WHERE scope_key=? ORDER BY id DESC LIMIT 20) AND id NOT IN (SELECT COALESCE(json_extract(payload,'$.quote_id'),0) FROM billing_rules)`, q.ScopeKey, q.ScopeKey)
	if err != nil {
		return 0, err
	}
	return id, tx.Commit()
}
func readPriceQuote(ex sqlExecutor, id int64) (*domain.PriceQuoteSnapshot, error) {
	var raw string
	err := ex.QueryRow("SELECT payload FROM price_quotes WHERE id=?", id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var q domain.PriceQuoteSnapshot
	err = json.Unmarshal([]byte(raw), &q)
	q.ID = id
	return &q, err
}
func (db *DB) PriceQuote(id int64) (*domain.PriceQuoteSnapshot, error) {
	return readPriceQuote(db.DB, id)
}
func (db *DB) PriceQuotes(model string) ([]domain.PriceQuoteSnapshot, error) {
	// The publisher's name is joined here rather than stored in the payload:
	// the numbers are the snapshot, the name is a label that may be corrected.
	// `purpose=reference` rows have no site (the model catalog publishes them),
	// so the join is a LEFT one and the name stays empty for those.
	rows, err := db.Query("SELECT q.id,q.payload,COALESCE(s.name,'') FROM price_quotes q LEFT JOIN sites s ON s.id=q.site_id WHERE (?='' OR q.model=?) AND q.id=(SELECT MAX(p.id) FROM price_quotes p WHERE p.scope_key=q.scope_key) ORDER BY q.id DESC LIMIT 500", model, model)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []domain.PriceQuoteSnapshot{}
	for rows.Next() {
		var id int64
		var raw, siteName string
		if err = rows.Scan(&id, &raw, &siteName); err != nil {
			return nil, err
		}
		var q domain.PriceQuoteSnapshot
		if err = json.Unmarshal([]byte(raw), &q); err != nil {
			return nil, err
		}
		q.ID = id
		q.SiteName = siteName
		out = append(out, q)
	}
	return out, rows.Err()
}

// LatestCatalogReferenceQuote returns the newest usable USD reference price
// for model: purpose=reference, status=calculable, positive token rates and
// not expired. It powers the estimated-cost fallback when no explicit billing
// rule exists, and returns nil when the catalog has nothing usable.
func (db *DB) LatestCatalogReferenceQuote(model string) (*domain.PriceQuoteSnapshot, error) {
	model = strings.TrimSpace(model)
	if model == "" {
		return nil, nil
	}
	if q, err := db.usableCatalogReferenceQuote(model); err != nil || q != nil {
		if q != nil {
			q.Model = model
			q.MatchKind = "exact"
		}
		return q, err
	}
	names, err := db.catalogReferenceModels()
	if err != nil {
		return nil, err
	}
	for _, match := range rankCatalogReferenceModels(model, names) {
		q, err := db.usableCatalogReferenceQuote(match.model)
		if err != nil {
			return nil, err
		}
		if q != nil {
			q.Model = match.model
			q.MatchKind = match.kind
			return q, nil
		}
	}
	return nil, nil
}

// usableCatalogReferenceQuote is the exact-model lookup behind
// LatestCatalogReferenceQuote.
func (db *DB) usableCatalogReferenceQuote(model string) (*domain.PriceQuoteSnapshot, error) {
	rows, err := db.Query("SELECT id,payload FROM price_quotes WHERE model=? AND purpose='reference' ORDER BY observed_at DESC, id DESC LIMIT 32", model)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	now := time.Now().UTC()
	for rows.Next() {
		var id int64
		var raw string
		if err = rows.Scan(&id, &raw); err != nil {
			return nil, err
		}
		var q domain.PriceQuoteSnapshot
		if err = json.Unmarshal([]byte(raw), &q); err != nil {
			continue
		}
		q.ID = id
		if q.Status != "calculable" || q.Unit.Kind != "iso" || !strings.EqualFold(q.Unit.Code, "USD") {
			continue
		}
		if q.Values.Input == nil || q.Values.Output == nil {
			continue
		}
		if *q.Values.Input < 0 || *q.Values.Output < 0 || (*q.Values.Input == 0 && *q.Values.Output == 0) {
			continue
		}
		if q.ExpiresAt != "" {
			if exp, perr := time.Parse(time.RFC3339Nano, q.ExpiresAt); perr == nil && !exp.After(now) {
				continue
			}
		}
		return &q, nil
	}
	return nil, rows.Err()
}

func (db *DB) catalogReferenceModels() ([]string, error) {
	rows, err := db.Query("SELECT DISTINCT model FROM price_quotes WHERE purpose='reference' AND model <> '' ORDER BY model")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		names = append(names, name)
	}
	return names, rows.Err()
}

type catalogReferenceMatch struct {
	model string
	kind  string
	score int
}

// rankCatalogReferenceModels maps a requested upstream model name onto catalog
// reference models. Beyond an exact match it tolerates:
//   - a different letter case
//   - a provider prefix (vendor/model)
//   - variant suffixes or prefixes separated by punctuation, e.g.
//     deepseek-v4.1-flash-fuli or 慢-deepseek-v4.1-flash matching
//     deepseek-v4.1-flash
//
// The longest matching catalog name wins so a specific catalog entry is never
// shadowed by a shorter prefix of it.
func rankCatalogReferenceModels(model string, names []string) []catalogReferenceMatch {
	trimmed := strings.TrimSpace(model)
	lower := strings.ToLower(trimmed)
	stripped := stripProviderPrefix(lower)
	var out []catalogReferenceMatch
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		n := strings.ToLower(strings.TrimSpace(name))
		if n == "" || name == trimmed {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		switch {
		case n == lower:
			out = append(out, catalogReferenceMatch{model: name, kind: "case_insensitive", score: 1000 + len(n)})
		case stripProviderPrefix(n) == stripped:
			out = append(out, catalogReferenceMatch{model: name, kind: "provider_prefix", score: 900 + len(n)})
		case modelTokenBoundaryMatch(lower, n):
			out = append(out, catalogReferenceMatch{model: name, kind: "variant", score: 800 + len(n)})
		case modelTokenBoundaryMatch(n, lower):
			out = append(out, catalogReferenceMatch{model: name, kind: "variant", score: 700 - (len(n) - len(lower))})
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].score != out[j].score {
			return out[i].score > out[j].score
		}
		return out[i].model < out[j].model
	})
	return out
}

func stripProviderPrefix(name string) string {
	if i := strings.LastIndex(name, "/"); i >= 0 && i+1 < len(name) {
		return name[i+1:]
	}
	return name
}

// modelTokenBoundaryMatch reports whether needle appears in haystack at token
// boundaries (the characters on either side are not ASCII letters or digits).
func modelTokenBoundaryMatch(haystack, needle string) bool {
	h := []rune(strings.ToLower(haystack))
	n := []rune(strings.ToLower(needle))
	if len(n) < 4 || len(h) < len(n) {
		return false
	}
	for i := 0; i+len(n) <= len(h); i++ {
		match := true
		for j := range n {
			if h[i+j] != n[j] {
				match = false
				break
			}
		}
		if !match {
			continue
		}
		beforeOK := i == 0 || !isModelTokenRune(h[i-1])
		afterOK := i+len(n) == len(h) || !isModelTokenRune(h[i+len(n)])
		if beforeOK && afterOK {
			return true
		}
	}
	return false
}

func isModelTokenRune(r rune) bool {
	return (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
}

// CatalogUnmatchedModel describes an upstream model seen recently whose name
// has no usable reference quote in the catalog even after variant matching.
// RequestedModels lists the route/downstream aliases that forwarded to it, so
// an operator can tell 大肥鱼 (alias) from its real upstream model.
type CatalogUnmatchedModel struct {
	Model           string   `json:"model"`
	RequestedModels []string `json:"requested_models,omitempty"`
	Requests        int64    `json:"requests"`
	LastSeen        string   `json:"last_seen,omitempty"`
}

// UnmatchedCatalogModels aggregates recent proxy logs by *effective* upstream
// model (upstream_model when recorded, otherwise the requested model) and
// returns the busiest ones that still cannot be matched to a catalog reference
// quote. Aggregating by the requested model would misreport route aliases as
// unmatched even though their upstream model prices fine.
func (db *DB) UnmatchedCatalogModels(days, limit int) ([]CatalogUnmatchedModel, error) {
	if days <= 0 {
		days = 7
	}
	if days > 90 {
		days = 90
	}
	if limit <= 0 {
		limit = 10
	}
	if limit > 50 {
		limit = 50
	}
	rows, err := db.Query(`SELECT effective, COUNT(*) AS c, MAX(created_at) AS last_seen, GROUP_CONCAT(DISTINCT requested) AS aliases
		FROM (
			SELECT CASE WHEN COALESCE(upstream_model, '') <> '' THEN upstream_model ELSE model END AS effective,
			       model AS requested, created_at
			FROM proxy_logs
			WHERE created_at >= datetime('now', ?) AND model <> ''
		)
		GROUP BY effective ORDER BY c DESC, effective LIMIT 200`, fmt.Sprintf("-%d days", days))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type row struct {
		model    string
		requests int64
		lastSeen string
		aliases  string
	}
	var candidates []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.model, &r.requests, &r.lastSeen, &r.aliases); err != nil {
			return nil, err
		}
		candidates = append(candidates, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out := make([]CatalogUnmatchedModel, 0, limit)
	for _, c := range candidates {
		quote, err := db.LatestCatalogReferenceQuote(c.model)
		if err != nil {
			return nil, err
		}
		if quote != nil {
			continue
		}
		item := CatalogUnmatchedModel{Model: c.model, Requests: c.requests, LastSeen: c.lastSeen}
		if aliases := splitDistinctAliases(c.aliases); len(aliases) > 0 {
			item.RequestedModels = aliases
		}
		out = append(out, item)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func splitDistinctAliases(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]string, 0, 4)
	for _, part := range strings.Split(raw, ",") {
		name := strings.TrimSpace(part)
		if name == "" {
			continue
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// ResolveBillingLayer is shared by the relay and the public price preview.
// An explicit inherit suppresses that scope's legacy columns; free stops fallback.
func (db *DB) ResolveBillingLayer(model, upstream string, memberID int64) (domain.PriceLayer, bool, error) {
	if memberID > 0 {
		key := strconv.FormatInt(memberID, 10)
		r, err := db.BillingRule("member", key)
		if err != nil {
			return domain.PriceLayer{}, false, err
		}
		if r != nil {
			if r.State != "inherit" {
				return r.Layer("member", key), true, nil
			}
		} else {
			l, found, err := db.RouteMember.MemberPricing(memberID)
			if err != nil {
				return l, false, err
			}
			if found && l.Priced() {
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
		r, err := db.BillingRule("model", name)
		if err != nil {
			return domain.PriceLayer{}, false, err
		}
		if r != nil {
			if r.State != "inherit" {
				return r.Layer("model", name), true, nil
			}
			continue
		}
		m, err := db.ModelMetadata.Get(name)
		if err != nil {
			return domain.PriceLayer{}, false, err
		}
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

func quoteConversion(q domain.PriceQuoteSnapshot, usdPerUnit *float64) (float64, error) {
	if q.Unit.Kind == "unknown" {
		return 0, fmt.Errorf("unknown quote unit cannot be copied")
	}
	// A ladder quote is calculable money like any other: the rungs are the
	// price, and the currency conversion applies to each of them.
	if q.Status != "calculable" && q.Status != "tiered" {
		return 0, fmt.Errorf("quote is not calculable: %s", q.Status)
	}
	if q.ExpiresAt != "" {
		expiry, err := time.Parse(time.RFC3339Nano, q.ExpiresAt)
		if err != nil || !time.Now().Before(expiry) {
			return 0, fmt.Errorf("quote expired")
		}
	}
	if q.Unit.Kind == "iso" && strings.EqualFold(q.Unit.Code, "USD") {
		return 1, nil
	}
	if usdPerUnit == nil || *usdPerUnit <= 0 || math.IsNaN(*usdPerUnit) || math.IsInf(*usdPerUnit, 0) || *usdPerUnit > 1e9 {
		return 0, fmt.Errorf("declare USD per native unit before copying this quote")
	}
	return *usdPerUnit, nil
}

// quoteCopyable accepts a price the operator could rely on: it must describe a
// calculable price — flat, windowed, or a ladder — and must not have expired.
// "Is it the newest row" is deliberately not part of this check — the copied
// payload is immutable, the confirmation shows the exact values, and a
// background refresh must not turn a reviewed quote into a conflict.
func quoteCopyable(q domain.PriceQuoteSnapshot) error {
	if q.Status != "calculable" && q.Status != "tiered" {
		return fmt.Errorf("quote is not calculable: %s", q.Status)
	}
	if q.ExpiresAt != "" {
		if expires, err := time.Parse(time.RFC3339Nano, q.ExpiresAt); err == nil && !expires.After(time.Now()) {
			return ErrPriceConflict
		}
	}
	return nil
}

// CopyQuoteRule copies exactly one immutable quote, under a latest-version gate.
// Future observations do not update the resulting billing rule.
//
// The rule carries the whole price, not just its base: a ladder becomes
// price_tiers, time windows become price_schedule, and the windows keep the
// timezone they were published in. Dropping either would bill less than the
// site charges while the confirmation claimed the price had been copied.
func (db *DB) CopyQuoteRule(scope, key string, quoteID, expected int64, usdPerUnit *float64) (*domain.BillingRule, error) {
	q, err := db.PriceQuote(quoteID)
	if err != nil || q == nil {
		return nil, fmt.Errorf("quote missing")
	}
	if err = quoteCopyable(*q); err != nil {
		return nil, err
	}
	factor, err := quoteConversion(*q, usdPerUnit)
	if err != nil {
		return nil, err
	}
	if scope == "member" {
		var siteID int64
		var model, memberMap, routeMap string
		err = db.QueryRow("SELECT COALESCE(c.site_id,0),r.model_pattern,rm.mapping_json,r.mapping_json FROM route_members rm JOIN channels c ON c.id=rm.channel_id JOIN routes r ON r.id=rm.route_id WHERE rm.id=?", key).Scan(&siteID, &model, &memberMap, &routeMap)
		if err != nil {
			return nil, err
		}
		actual := domain.ResolveUpstreamModel(model, memberMap, routeMap)
		if q.Model != actual && q.Model != model {
			return nil, fmt.Errorf("quote model does not match member")
		}
		if q.SiteID > 0 && q.SiteID != siteID {
			return nil, fmt.Errorf("quote belongs to another site")
		}
	} else if q.Model != key {
		return nil, fmt.Errorf("quote model mismatch")
	}
	scale := func(v *float64, div float64) *float64 {
		if v == nil {
			return nil
		}
		n := *v * factor / div
		return &n
	}
	mode := q.Values.Mode
	if mode == "fixed" {
		mode = "request"
	}
	timezone := "UTC"
	if q.Timezone != "" {
		timezone = q.Timezone
	}
	r := domain.BillingRule{State: "explicit", Mode: mode, Timezone: timezone, Source: "quote_copy", QuoteID: quoteID, USDPerUnit: usdPerUnit}
	if len(q.Tiers) > 0 {
		// A ladder is the price. The flat columns stay unset so no reader can
		// mistake the short-prompt rung for the whole price.
		//
		// Quote amounts are per 1M tokens; a rule's rates are per 1k, rungs
		// included. Copying the rungs without that division overcharges by a
		// thousand on every request.
		r.Mode = "token"
		r.Tiers = make([]domain.PriceTier, len(q.Tiers))
		for i, tier := range q.Tiers {
			tier.Prompt *= factor / 1000
			tier.Completion *= factor / 1000
			tier.Cache *= factor / 1000
			tier.PerRequest *= factor
			r.Tiers[i] = tier
		}
	} else {
		r.Input = scale(q.Values.Input, 1000)
		r.Output = scale(q.Values.Output, 1000)
		r.CacheRead = scale(q.Values.CacheRead, 1000)
		r.CacheWrite = scale(q.Values.CacheWrite, 1000)
		r.PerRequest = scale(q.Values.PerRequest, 1)
	}
	if len(q.Windows) > 0 {
		// A window is a multiplier on the layer, so it copies as published — but
		// only with its own timezone, or the hours would mean the gateway's.
		r.Windows = append([]domain.PriceWindow(nil), q.Windows...)
	}
	return db.SaveBillingRule(scope, key, r, expected)
}

func validateQuoteTarget(ex sqlExecutor, scope, key string, q domain.PriceQuoteSnapshot) error {
	if scope == "model" {
		if key != q.Model {
			return fmt.Errorf("quote model mismatch")
		}
		return nil
	}
	var siteID int64
	var model, memberMap, routeMap, group string
	err := ex.QueryRow(`SELECT COALESCE(c.site_id,0),r.model_pattern,rm.mapping_json,r.mapping_json,c.group_name FROM route_members rm JOIN channels c ON c.id=rm.channel_id JOIN routes r ON r.id=rm.route_id WHERE rm.id=?`, key).Scan(&siteID, &model, &memberMap, &routeMap, &group)
	if err != nil {
		return err
	}
	if q.Model != domain.ResolveUpstreamModel(model, memberMap, routeMap) && q.Model != model {
		return fmt.Errorf("quote model mismatch")
	}
	if q.SiteID > 0 && q.SiteID != siteID {
		return fmt.Errorf("quote belongs to another site")
	}
	if q.UpstreamGroup != "" && q.UpstreamGroup != normalizeGroupName(group) {
		return fmt.Errorf("quote group mismatch")
	}
	if q.AccountID > 0 {
		var accountID int64
		if err = ex.QueryRow(`SELECT COALESCE((SELECT a.id FROM credentials a WHERE a.id=c.credential_id AND a.site_id=c.site_id AND lower(trim(a.kind)) IN ('access_token','session') AND a.status='enabled' AND (length(a.secret_enc)>0 OR length(a.cookie_enc)>0)),(SELECT a.id FROM credentials a WHERE a.site_id=c.site_id AND lower(trim(a.kind)) IN ('access_token','session') AND a.status='enabled' AND (length(a.secret_enc)>0 OR length(a.cookie_enc)>0) ORDER BY a.id LIMIT 1),0) FROM route_members rm JOIN channels c ON c.id=rm.channel_id WHERE rm.id=?`, key).Scan(&accountID); err != nil {
			return err
		}
		if accountID != q.AccountID {
			return fmt.Errorf("quote account mismatch")
		}
	}
	return nil
}
