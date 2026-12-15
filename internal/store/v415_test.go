package store

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func floatPtr(v float64) *float64 { return &v }

func saveReferenceQuote(t *testing.T, db *DB, model string) {
	t.Helper()
	quote := domain.PriceQuoteSnapshot{
		Model: model, ScopeKey: "catalog:" + model, Source: "catalog", Purpose: "reference",
		Status: "calculable", Unit: domain.QuoteUnit{Kind: "iso", Code: "USD"},
		Values:    domain.QuoteValues{Mode: "token", Input: floatPtr(2), Output: floatPtr(8)},
		ExpiresAt: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano),
	}
	if _, err := db.SavePriceQuote(quote); err != nil {
		t.Fatalf("save quote %s: %v", model, err)
	}
}

func TestCatalogReferenceVariantMatching(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	saveReferenceQuote(t, db, "deepseek-v4.1-flash")
	saveReferenceQuote(t, db, "glm-5.3-flash")

	cases := []struct {
		model string
		ref   string
		kind  string
	}{
		{"deepseek-v4.1-flash", "deepseek-v4.1-flash", "exact"},
		{"DeepSeek-V4.1-Flash", "deepseek-v4.1-flash", "case_insensitive"},
		{"vendor/deepseek-v4.1-flash", "deepseek-v4.1-flash", "provider_prefix"},
		{"deepseek-v4.1-flash-fuli", "deepseek-v4.1-flash", "variant"},
		{"slow-deepseek-v4.1-flash", "deepseek-v4.1-flash", "variant"},
		{"glm-5.3-flash-img", "glm-5.3-flash", "variant"},
	}
	for _, tc := range cases {
		quote, err := db.LatestCatalogReferenceQuote(tc.model)
		if err != nil {
			t.Fatalf("lookup %s: %v", tc.model, err)
		}
		if quote == nil {
			t.Fatalf("lookup %s: no quote", tc.model)
		}
		if quote.Model != tc.ref || quote.MatchKind != tc.kind {
			t.Fatalf("lookup %s = (%s, %s), want (%s, %s)", tc.model, quote.Model, quote.MatchKind, tc.ref, tc.kind)
		}
	}
	// A token that is only a fragment of a catalog name must not match.
	if quote, err := db.LatestCatalogReferenceQuote("mydeepseek-v4.1-flashpro"); err != nil || quote != nil {
		t.Fatalf("fragment lookup = (%v, %v), want nil", quote, err)
	}
}

func TestUnmatchedCatalogModels(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	saveReferenceQuote(t, db, "deepseek-v4.1-flash")
	for _, model := range []string{"deepseek-v4.1-flash-fuli", "deepseek-v4.1-flash-fuli", "mystery-model-xyz"} {
		if _, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "req-" + model + "-" + time.Now().Format("150405.000"), Model: model, Status: 200}); err != nil {
			t.Fatal(err)
		}
	}
	items, err := db.UnmatchedCatalogModels(7, 10)
	if err != nil {
		t.Fatal(err)
	}
	// deepseek-v4.1-flash-fuli now matches via variant, leaving only mystery-model-xyz.
	if len(items) != 1 || items[0].Model != "mystery-model-xyz" {
		t.Fatalf("unmatched = %+v, want only mystery-model-xyz", items)
	}
}

func TestProxyLogCacheHitFilter(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "upstream-1", Model: "m", Status: 200}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "cached-1", Model: "m", Status: 200, CacheHit: true, CompletionOutcome: "ok"}); err != nil {
		t.Fatal(err)
	}
	rows, err := db.ProxyLog.ListFilter(ProxyLogFilter{CacheHitOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].RequestID != "cached-1" || !rows[0].CacheHit {
		t.Fatalf("cache-hit filter = %+v", rows)
	}
}
