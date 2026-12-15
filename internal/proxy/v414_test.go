package proxy

import (
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/crypto"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/usage"
)

func float64Ptr(v float64) *float64 { return &v }

func TestCatalogEstimateFallback(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	enc, _ := crypto.New("catalog-estimate-key")
	service, err := buildPoolService(db, enc)
	if err != nil {
		t.Fatal(err)
	}
	quote := domain.PriceQuoteSnapshot{
		Model: "est-model", ScopeKey: "catalog:est-model", Source: "catalog", Purpose: "reference",
		Status: "calculable", Unit: domain.QuoteUnit{Kind: "iso", Code: "USD"},
		Values:    domain.QuoteValues{Mode: "token", Input: float64Ptr(2), Output: float64Ptr(8), CacheRead: float64Ptr(0.5)},
		ExpiresAt: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano),
	}
	if _, err := db.SavePriceQuote(quote); err != nil {
		t.Fatal(err)
	}
	tokens := usage.Tokens{PromptTokens: 1000, CompletionTokens: 1000}
	req := Request{Model: "est-model"}

	// Default behaviour: no explicit rule -> estimate from the catalog quote.
	service.SetCatalogPriceEstimate(true)
	cost, status, evidence := service.billingDecision(req, tokens)
	if status != "estimated" {
		t.Fatalf("status = %q, want estimated", status)
	}
	if cost < 0.0099 || cost > 0.0101 {
		t.Fatalf("cost = %v, want ~0.01 (2/1M input + 8/1M output)", cost)
	}
	if !strings.Contains(evidence, `"estimate_source":"catalog_reference"`) || !strings.Contains(evidence, `"estimated":true`) {
		t.Fatalf("evidence missing catalog estimate markers: %s", evidence)
	}

	// Disabled: unpriced stays cost 0.
	service.SetCatalogPriceEstimate(false)
	cost, status, _ = service.billingDecision(req, tokens)
	if status != "unpriced" || cost != 0 {
		t.Fatalf("disabled fallback = (%v, %q), want (0, unpriced)", cost, status)
	}

	// Expired reference quote is ignored.
	service.SetCatalogPriceEstimate(true)
	expired := quote
	expired.ScopeKey = "catalog:est-model-expired"
	expired.Model = "est-model-expired"
	expired.ExpiresAt = time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)
	if _, err := db.SavePriceQuote(expired); err != nil {
		t.Fatal(err)
	}
	cost, status, _ = service.billingDecision(Request{Model: "est-model-expired"}, tokens)
	if status != "unpriced" || cost != 0 {
		t.Fatalf("expired quote fallback = (%v, %q), want (0, unpriced)", cost, status)
	}
}

func TestIsReasoningRequest(t *testing.T) {
	cases := []struct {
		body string
		want bool
	}{
		{`{"messages":[]}`, false},
		{`{"messages":[],"temperature":0.2}`, false},
		{`{"messages":[],"reasoning_effort":"high"}`, true},
		{`{"messages":[],"reasoning_effort":"none"}`, false},
		{`{"messages":[],"reasoning":{"effort":"medium"}}`, true},
		{`{"messages":[],"reasoning":null}`, false},
		{`{"messages":[],"thinking":{"type":"enabled","budget_tokens":4096}}`, true},
		{`{"messages":[],"thinking":{"type":"disabled"}}`, false},
		{`{"messages":[],"thinking":true}`, true},
		{`{"messages":[],"thinking":false}`, false},
		{`{"messages":[],"enable_thinking":true}`, true},
		{`not json`, false},
	}
	for _, tc := range cases {
		if got := isReasoningRequest([]byte(tc.body)); got != tc.want {
			t.Fatalf("isReasoningRequest(%s) = %v, want %v", tc.body, got, tc.want)
		}
	}
}

func TestRelaxFirstByteForReasoning(t *testing.T) {
	defaults := AttemptTimeouts{FirstByte: streamFirstByteTimeout, Idle: streamIdleTimeout}
	got := RelaxFirstByteForReasoning(defaults, 3)
	if got.FirstByte != 90*time.Second || got.Idle != streamIdleTimeout {
		t.Fatalf("relaxed timeouts = %+v, want first byte 90s and idle unchanged", got)
	}
	if off := RelaxFirstByteForReasoning(defaults, 1); off.FirstByte != streamFirstByteTimeout {
		t.Fatalf("multiplier 1 should disable relaxation, got %v", off.FirstByte)
	}
	explicit := AttemptTimeouts{FirstByte: 45 * time.Second, Idle: 0}
	if kept := RelaxFirstByteForReasoning(explicit, 3); kept.FirstByte != 45*time.Second {
		t.Fatalf("explicit policy should win, got %v", kept.FirstByte)
	}
}

func TestLearnRejectedModalities(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	service := &Service{db: db}

	// Specific rejection narrows only that input modality.
	if err := db.ModelCapability.Upsert(&domain.Capability{
		Model: "vision-model", InputModalities: []string{"text", "image", "audio"},
		OutputModalities: []string{"text", "audio"}, Source: domain.CapabilitySourceLearned,
	}); err != nil {
		t.Fatal(err)
	}
	service.learnRejectedModalities("vision-model", "alias", "image input is not supported for this model", nil, nil)
	got, err := db.ModelCapability.Get("vision-model")
	if err != nil || got == nil {
		t.Fatal(err)
	}
	if strings.Join(got.InputModalities, ",") != "text,audio" {
		t.Fatalf("input modalities = %v, want [text audio]", got.InputModalities)
	}
	if strings.Join(got.OutputModalities, ",") != "text,audio" {
		t.Fatalf("output modalities should be unchanged, got %v", got.OutputModalities)
	}

	// Generic modality rejection infers the side from what the request carried.
	if err := db.ModelCapability.Upsert(&domain.Capability{
		Model: "generic-model", InputModalities: []string{"text", "image"},
		OutputModalities: []string{"text", "audio"}, Source: domain.CapabilitySourceLearned,
	}); err != nil {
		t.Fatal(err)
	}
	service.learnRejectedModalities("generic-model", "alias",
		"request requires unsupported input or output modalities; change the input or requested output modalities",
		[]byte(`{"modalities":["text","audio"],"messages":[]}`),
		map[string]struct{}{RequestTypeImage: {}})
	got, err = db.ModelCapability.Get("generic-model")
	if err != nil || got == nil {
		t.Fatal(err)
	}
	if strings.Join(got.InputModalities, ",") != "text" {
		t.Fatalf("generic input modalities = %v, want [text]", got.InputModalities)
	}
	if strings.Join(got.OutputModalities, ",") != "text" {
		t.Fatalf("generic output modalities = %v, want [text]", got.OutputModalities)
	}

	// Manual rows are never overwritten.
	if err := db.ModelCapability.Upsert(&domain.Capability{
		Model: "manual-model", InputModalities: []string{"text", "image"},
		Source: domain.CapabilitySourceManual,
	}); err != nil {
		t.Fatal(err)
	}
	service.learnRejectedModalities("manual-model", "alias", "image input is not supported", nil, nil)
	got, err = db.ModelCapability.Get("manual-model")
	if err != nil || got == nil {
		t.Fatal(err)
	}
	if strings.Join(got.InputModalities, ",") != "text,image" {
		t.Fatalf("manual capability was modified: %v", got.InputModalities)
	}
}
