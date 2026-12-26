package store

import (
	"encoding/json"
	"fmt"
	"log"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/usage"
)

// CatalogReferenceLayerForModels builds an estimated token price layer from the
// newest usable catalog reference quote matching any candidate model name. It
// is shared by live billing estimates and the historical usage backfill so both
// use identical matching and pricing.
func (db *DB) CatalogReferenceLayerForModels(models ...string) (domain.PriceLayer, bool) {
	seen := map[string]struct{}{}
	for _, model := range models {
		model = strings.TrimSpace(model)
		if model == "" {
			continue
		}
		if _, dup := seen[model]; dup {
			continue
		}
		seen[model] = struct{}{}
		quote, err := db.LatestCatalogReferenceQuote(model)
		if err != nil {
			log.Printf("store: catalog reference quote model=%s: %v", model, err)
			continue
		}
		if quote == nil {
			continue
		}
		return catalogReferenceLayerFromQuote(quote), true
	}
	return domain.PriceLayer{}, false
}

func catalogReferenceLayerFromQuote(quote *domain.PriceQuoteSnapshot) domain.PriceLayer {
	prompt := *quote.Values.Input / 1000
	completion := *quote.Values.Output / 1000
	layer := domain.PriceLayer{
		Prompt:         prompt,
		Completion:     completion,
		State:          "estimated",
		Mode:           "token",
		Owner:          quote.ScopeKey,
		Source:         "catalog_reference",
		QuoteID:        quote.ID,
		Timezone:       "UTC",
		CachePresent:   true,
		ReferenceModel: quote.Model,
		MatchKind:      quote.MatchKind,
	}
	if quote.Values.CacheRead != nil {
		layer.Cache = *quote.Values.CacheRead / 1000
	} else {
		// No cache-read reference: charge cached input at the input rate
		// rather than throwing the whole estimate away as price_missing.
		layer.Cache = prompt
	}
	cacheWrite := prompt
	if quote.Values.CacheWrite != nil {
		cacheWrite = *quote.Values.CacheWrite / 1000
	}
	layer.CacheWrite = &cacheWrite
	return layer
}

// BackfillUnmatchedModel lists a model that still had no catalog reference
// quote during a backfill.
type BackfillUnmatchedModel struct {
	Model   string `json:"model"`
	Records int64  `json:"records"`
}

// BackfillCatalogEstimatesResult summarizes a historical unpriced-usage
// backfill run.
type BackfillCatalogEstimatesResult struct {
	Days          int                      `json:"days"`
	Scanned       int                      `json:"scanned"`
	Matched       int                      `json:"matched"`
	Unmatched     int                      `json:"unmatched"`
	Skipped       int                      `json:"skipped"`
	ZeroToken     int64                    `json:"zero_token"`
	EstimatedCost float64                  `json:"estimated_cost"`
	UnmatchedTop  []BackfillUnmatchedModel `json:"unmatched_top,omitempty"`
}

// BackfillCatalogEstimates estimates historical usage_records rows that are
// still billing_status='unpriced' from their catalog reference quote. It only
// touches unpriced rows with tokens inside the window, sets billing_status to
// 'estimated' and records backfill evidence. It is idempotent (rows already
// priced/estimated are skipped) and never changes downstream quota usage.
func (db *DB) BackfillCatalogEstimates(days int) (BackfillCatalogEstimatesResult, error) {
	if days <= 0 {
		days = 90
	}
	if days > 365 {
		days = 365
	}
	res := BackfillCatalogEstimatesResult{Days: days}
	// Rows with zero tokens (no usage reported at all) can never be priced from
	// a reference quote; settle them at zero so the unpriced coverage count can
	// actually reach zero instead of pinning one record forever.
	if zeroUpdate, err := db.Exec(`UPDATE usage_records
		SET cost = 0, billing_status = 'settled', billing_evidence = ?
		WHERE billing_status = 'unpriced' AND COALESCE(total_tokens, 0) <= 0 AND created_at >= datetime('now', ?)`,
		`{"zero_tokens":true,"backfill":true}`, fmt.Sprintf("-%d days", days)); err != nil {
		return res, err
	} else if n, _ := zeroUpdate.RowsAffected(); n > 0 {
		res.ZeroToken = n
	}
	rows, err := db.Query(`SELECT u.id, u.request_id, u.model, COALESCE(u.path, ''),
			COALESCE(u.prompt_tokens, 0), COALESCE(u.completion_tokens, 0), COALESCE(u.total_tokens, 0),
			COALESCE(u.cache_read_tokens, 0), COALESCE(u.cache_creation_tokens, 0), u.created_at,
			COALESCE((
				SELECT p.upstream_model FROM proxy_logs p
				WHERE p.request_id = u.request_id AND COALESCE(p.upstream_model, '') <> ''
				ORDER BY p.id DESC LIMIT 1
			), '') AS upstream_model
		FROM usage_records u
		WHERE u.billing_status = 'unpriced'
		  AND COALESCE(u.total_tokens, 0) > 0
		  AND u.created_at >= datetime('now', ?)
		ORDER BY u.id LIMIT 100000`, fmt.Sprintf("-%d days", days))
	if err != nil {
		return res, err
	}
	type record struct {
		id                  int64
		requestID           string
		model               string
		path                string
		promptTokens        int
		completionTokens    int
		totalTokens         int
		cacheReadTokens     int
		cacheCreationTokens int
		createdAt           time.Time
		upstreamModel       string
	}
	var records []record
	for rows.Next() {
		var r record
		if err := rows.Scan(&r.id, &r.requestID, &r.model, &r.path,
			&r.promptTokens, &r.completionTokens, &r.totalTokens,
			&r.cacheReadTokens, &r.cacheCreationTokens, scanTime(&r.createdAt), &r.upstreamModel); err != nil {
			rows.Close()
			return res, err
		}
		records = append(records, r)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return res, err
	}
	rows.Close()

	unmatchedCounts := map[string]int64{}
	for _, r := range records {
		res.Scanned++
		layer, ok := db.CatalogReferenceLayerForModels(r.model, r.upstreamModel)
		if !ok {
			res.Unmatched++
			key := strings.TrimSpace(r.upstreamModel)
			if key == "" {
				key = r.model
			}
			unmatchedCounts[key]++
			continue
		}
		// usage_records does not store whether prompt/input includes cache hits.
		// OpenAI-style paths include them; Anthropic /v1/messages reports input
		// tokens separately from cache_read_input_tokens.
		promptIncludesCacheRead := r.path != "messages" && r.promptTokens >= r.cacheReadTokens
		tokens := usage.Tokens{
			PromptTokens:            r.promptTokens,
			CompletionTokens:        r.completionTokens,
			TotalTokens:             r.totalTokens,
			CacheReadTokens:         r.cacheReadTokens,
			CacheCreationTokens:     r.cacheCreationTokens,
			PromptIncludesCacheRead: promptIncludesCacheRead,
		}
		input := tokens.BillingInputTokens()
		rates := layer.Rates(input, r.createdAt)
		ordinary := input - max(tokens.CacheCreationTokens, 0)
		if ordinary < 0 {
			ordinary = 0
		}
		ratio := 1.0
		cost, valid := domain.DecimalCharge(rates, ordinary, tokens.CompletionTokens, tokens.CacheReadTokens, tokens.CacheCreationTokens, ratio)
		if !valid {
			res.Skipped++
			continue
		}
		evidence, err := json.Marshal(map[string]any{
			"owner":                      layer.Owner,
			"source":                     layer.Source,
			"quote_id":                   layer.QuoteID,
			"rule_state":                 layer.State,
			"estimated":                  true,
			"estimate_source":            "catalog_reference",
			"reference_model":            layer.ReferenceModel,
			"match_kind":                 layer.MatchKind,
			"backfill":                   true,
			"requested_model":            r.model,
			"upstream_model":             r.upstreamModel,
			"rates":                      rates,
			"ratio":                      ratio,
			"ordinary_input_tokens":      ordinary,
			"cache_read_tokens":          tokens.CacheReadTokens,
			"cache_write_tokens":         tokens.CacheCreationTokens,
			"completion_tokens":          tokens.CompletionTokens,
			"prompt_includes_cache_read": promptIncludesCacheRead,
		})
		if err != nil {
			res.Skipped++
			continue
		}
		update, err := db.Exec(`UPDATE usage_records SET cost = ?, billing_status = 'estimated', billing_evidence = ?
			WHERE id = ? AND billing_status = 'unpriced'`, cost, string(evidence), r.id)
		if err != nil {
			return res, err
		}
		if n, _ := update.RowsAffected(); n > 0 {
			res.Matched++
			res.EstimatedCost += cost
		} else {
			res.Skipped++
		}
	}
	res.EstimatedCost = math.Round(res.EstimatedCost*1e6) / 1e6
	if len(unmatchedCounts) > 0 {
		top := make([]BackfillUnmatchedModel, 0, len(unmatchedCounts))
		for model, count := range unmatchedCounts {
			top = append(top, BackfillUnmatchedModel{Model: model, Records: count})
		}
		sort.Slice(top, func(i, j int) bool {
			if top[i].Records != top[j].Records {
				return top[i].Records > top[j].Records
			}
			return top[i].Model < top[j].Model
		})
		if len(top) > 10 {
			top = top[:10]
		}
		res.UnmatchedTop = top
	}
	return res, nil
}

// UsageBillingSummaryRow aggregates usage_records by billing status.
type UsageBillingSummaryRow struct {
	BillingStatus    string  `json:"billing_status"`
	Records          int64   `json:"records"`
	PromptTokens     int64   `json:"prompt_tokens"`
	CompletionTokens int64   `json:"completion_tokens"`
	CacheReadTokens  int64   `json:"cache_read_tokens"`
	Cost             float64 `json:"cost"`
	// Upstreams do not always report a total that adds up: some send
	// total_tokens ≠ prompt+completion, which makes the recorded total and the
	// cost derived from it disagree with what was actually metered. These two
	// columns surface that instead of leaving it buried in billing_evidence,
	// where the only way to see it was to open the database.
	//
	// Rows carrying cache detail are excluded, matching usage.Tokens.TotalDrift:
	// when an upstream bills cache reads or cache creation separately, a total
	// larger than prompt+completion is legitimate, not a misreport. Counting
	// them here reported 1,549 tokens of drift where the comparable figure was
	// 421 — 72% of the alarm was an accounting convention.
	DriftRecords int64 `json:"drift_records"`
	DriftTokens  int64 `json:"drift_tokens"`
}

// UsageBillingSummary returns per-billing-status count/tokens/cost for the
// recent window so the console can show pricing coverage (settled/estimated/
// unpriced/cached).
func (db *DB) UsageBillingSummary(days int) ([]UsageBillingSummaryRow, error) {
	if days <= 0 {
		days = 7
	}
	if days > 365 {
		days = 365
	}
	rows, err := db.Query(`SELECT COALESCE(NULLIF(billing_status, ''), 'unpriced'),
			COUNT(*), COALESCE(SUM(prompt_tokens), 0), COALESCE(SUM(completion_tokens), 0),
			COALESCE(SUM(cache_read_tokens), 0), COALESCE(SUM(cost), 0),
			COALESCE(SUM(CASE WHEN COALESCE(cache_read_tokens, 0) = 0 AND COALESCE(cache_creation_tokens, 0) = 0 AND COALESCE(total_tokens, 0) <> COALESCE(prompt_tokens, 0) + COALESCE(completion_tokens, 0) THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN COALESCE(cache_read_tokens, 0) = 0 AND COALESCE(cache_creation_tokens, 0) = 0 THEN ABS(COALESCE(total_tokens, 0) - COALESCE(prompt_tokens, 0) - COALESCE(completion_tokens, 0)) ELSE 0 END), 0)
		FROM usage_records
		WHERE created_at >= datetime('now', ?)
		GROUP BY 1 ORDER BY 2 DESC`, fmt.Sprintf("-%d days", days))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]UsageBillingSummaryRow, 0, 6)
	for rows.Next() {
		var r UsageBillingSummaryRow
		if err := rows.Scan(&r.BillingStatus, &r.Records, &r.PromptTokens, &r.CompletionTokens, &r.CacheReadTokens, &r.Cost, &r.DriftRecords, &r.DriftTokens); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
