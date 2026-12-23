package proxy

import (
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/crypto"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/usage"
)

func TestCatalogVariantEstimateEvidence(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	enc, _ := crypto.New("v415-catalog-key")
	service, err := buildPoolService(db, enc)
	if err != nil {
		t.Fatal(err)
	}
	quote := domain.PriceQuoteSnapshot{
		Model: "deepseek-v4.1-flash", ScopeKey: "catalog:deepseek-v4.1-flash", Source: "catalog", Purpose: "reference",
		Status: "calculable", Unit: domain.QuoteUnit{Kind: "iso", Code: "USD"},
		Values:    domain.QuoteValues{Mode: "token", Input: float64Ptr(2), Output: float64Ptr(8)},
		ExpiresAt: time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano),
	}
	if _, err := db.SavePriceQuote(quote); err != nil {
		t.Fatal(err)
	}
	service.SetCatalogPriceEstimate(true)
	cost, status, evidence := service.billingDecision(Request{Model: "deepseek-v4.1-flash-fuli"}, usage.Tokens{PromptTokens: 1000, CompletionTokens: 1000})
	if status != "estimated" {
		t.Fatalf("status = %q, want estimated (evidence=%s)", status, evidence)
	}
	if cost < 0.0099 || cost > 0.0101 {
		t.Fatalf("cost = %v, want ~0.01", cost)
	}
	for _, want := range []string{`"reference_model":"deepseek-v4.1-flash"`, `"match_kind":"variant"`} {
		if !strings.Contains(evidence, want) {
			t.Fatalf("evidence missing %s: %s", want, evidence)
		}
	}
}

func TestFallbackErrorBrief(t *testing.T) {
	cases := []struct {
		detail string
		want   string
	}{
		{"", ""},
		{`{"error":{"message":"用户积分余额不足，请充值后重试"}}`, "account_error"},
		{`<html><body>Insufficient quota available</body></html>`, "account_error"},
		{`{"error":{"message":"未知模型 abc，请检查模型名称"}}`, "model_not_found"},
		{`{"error":{"message":"gpt-x is not available for this group"}}`, "model_not_found"},
		{`{"error":{"message":"No available channel for model deepseek-v4.1-flash-1214 under group Rice"}}`, "model_not_found"},
		{"当前分组 default 下对于模型 deepseek-v4.1-flash 无可用渠道", "model_not_found"},
		{`{"error":{"message":"This model only supports text input"}}`, "modality_rejected"},
		{`{"error":{"message":"{\"bad\":1}"}}`, `{"bad":1}`},
		{"line one\n\nline two", "line one line two"},
		// Per-request identifiers must not fragment the brief: the same failure
		// with two different request ids has to collapse to one label.
		{"invalid_request Invalid request parameters (request id: 202612211143389880817378268d9d6DvIxNZls)", "invalid_request Invalid request parameters"},
		{"invalid_request Invalid request parameters (request id: 202612211120011636115488268d9d6s792vi2Z)", "invalid_request Invalid request parameters"},
		{"invalid_request field messages is required (request id: 202612181607177198812478268d9d6a4RIa54n)", "invalid_request field messages is required"},
		{"upstream said request_id=abc123def and stopped", "upstream said and stopped"},
		{`{"error":"max_tokens (1048576) exceeds model's maximum output tokens (393216) for model deepseek-v4.1-flash:1017 (ref: 6f0a)"}`, "max_tokens (1048576) exceeds model's maximum output tokens (393216) for model deepseek-v4.1-flash:1017"},
		{`{"error":"invalid_request field messages is required"}`, "invalid_request field messages is required"},
	}
	longDetail := strings.Repeat("超长错误信息", 30)
	cases = append(cases, struct {
		detail string
		want   string
	}{longDetail, string([]rune(longDetail)[:119]) + "…"})
	for _, tc := range cases {
		if got := fallbackErrorBrief(tc.detail); got != tc.want {
			t.Fatalf("fallbackErrorBrief(%.30q) = %q, want %q", tc.detail, got, tc.want)
		}
	}
	// Non-retryable 4xx keeps a meaningful non-generic category.
	result := &relay.Result{StatusCode: 403}
	if got := errorBriefForAttempt(result, 403, "account_error"); got != "account_error" {
		t.Fatalf("account_error brief = %q", got)
	}
	if got := errorBriefForAttempt(result, 403, "upstream_status_403"); got != "" {
		t.Fatalf("generic 403 without detail should stay empty, got %q", got)
	}
	if got := errorBriefForAttempt(&relay.Result{StatusCode: 500}, 500, "upstream_status_500"); got != "upstream_status_500" {
		t.Fatalf("retryable status brief = %q", got)
	}
}

func TestRelayForAttemptSlowHeaderSelection(t *testing.T) {
	base := &stubRelay{}
	slow := &stubRelay{}
	service := &Service{relay: base, reasoningRelay: slow}
	service.SetSlowHeaderThreshold(60 * time.Second)

	if got := service.relayForAttempt(Request{OpenAIPath: "chat/completions"}, AttemptTimeouts{FirstByte: 30 * time.Second}); got != base {
		t.Fatal("ordinary request should use the default relay")
	}
	if got := service.relayForAttempt(Request{OpenAIPath: "chat/completions", Body: []byte(`{"reasoning_effort":"high"}`)}, AttemptTimeouts{FirstByte: 90 * time.Second}); got != slow {
		t.Fatal("reasoning request should use the long-header relay")
	}
	if got := service.relayForAttempt(Request{OpenAIPath: "chat/completions"}, AttemptTimeouts{FirstByte: 90 * time.Second, Idle: 300 * time.Second}); got != slow {
		t.Fatal("channel policy above the header timeout should use the long-header relay")
	}
	if got := service.relayForAttempt(Request{OpenAIPath: "chat/completions"}, AttemptTimeouts{FirstByte: 45 * time.Second}); got != base {
		t.Fatal("channel policy below the header timeout should keep the default relay")
	}
}
