package proxy

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

func TestIsAccountLevelError(t *testing.T) {
	cases := []struct {
		status int
		text   string
		want   bool
	}{
		{http.StatusForbidden, "insufficient_user_quota", true},
		{http.StatusForbidden, "预扣费额度失败, 用户剩余额度: $0.056", true},
		{http.StatusTooManyRequests, "You exceeded your current quota, please check your plan", true},
		{http.StatusForbidden, "link_required: 免费访问需要绑定 GitHub 账号", true},
		{http.StatusUnauthorized, "account suspended", true},
		{http.StatusPaymentRequired, "insufficient balance", true},
		// Plain-text balance errors seen in production (word order variants) and
		// common credit/funds phrasings must all be treated as account-level.
		{http.StatusForbidden, "Insufficient account balance", true},
		{http.StatusPaymentRequired, "Insufficient credits", true},
		{http.StatusPaymentRequired, "insufficient funds", true},
		{http.StatusPaymentRequired, "You are out of credits", true},
		{http.StatusForbidden, "Your credit limit has been reached", true},
		{http.StatusForbidden, "insufficient permissions", false},
		{http.StatusBadRequest, "balanced parentheses missing", false},
		{http.StatusForbidden, "forbidden", false},
		{http.StatusBadRequest, "invalid request body", false},
		{http.StatusForbidden, "", false},
		// 5xx is already retryable through the normal path; do not relabel it.
		{http.StatusInternalServerError, "insufficient_quota", false},
	}
	for _, tc := range cases {
		if got := isAccountLevelError(tc.status, tc.text); got != tc.want {
			t.Errorf("isAccountLevelError(%d, %q) = %v, want %v", tc.status, tc.text, got, tc.want)
		}
	}
}

func TestClassifyForChannelFlagsAccountErrors(t *testing.T) {
	result := response(http.StatusForbidden, `{"error":{"code":"insufficient_user_quota","message":"预扣费额度失败, 用户剩余额度: $0.056"}}`)
	category, retryable := classifyForChannel(result, domain.RetryConfig{})
	if category != "account_error" || !retryable {
		t.Fatalf("classifyForChannel = (%q, %v), want (account_error, true)", category, retryable)
	}
	// A plain 403 (not account-level) stays non-retryable for this channel.
	plain := response(http.StatusForbidden, `{"error":{"message":"forbidden"}}`)
	if category, retryable := classifyForChannel(plain, domain.RetryConfig{}); category == "account_error" || retryable {
		t.Fatalf("plain 403 classified as (%q, %v), want non-retryable non-account error", category, retryable)
	}
}

func TestAccountErrorFailsOverWithLongCooldown(t *testing.T) {
	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusForbidden, `{"error":{"code":"insufficient_user_quota","message":"预扣费额度失败, 用户剩余额度: $0.056"}}`),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)
	result := service.ChatCompletions(context.Background(), Request{RequestID: "req-quota", Model: "model", Body: []byte(`{"model":"model"}`)})
	defer result.Body.Close()
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(upstream.calls) != 2 || !strings.Contains(upstream.calls[0], "high.example") || !strings.Contains(upstream.calls[1], "low.example") {
		t.Fatalf("expected one attempt per channel, got %#v", upstream.calls)
	}
	high, _ := db.RouteMember.GetByID(highMember)
	if high.CooldownUntil == nil {
		t.Fatalf("account error did not cool the member down: %+v", high)
	}
	now := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	if got := high.CooldownUntil.Sub(now); got < accountErrorCooldown-time.Second {
		t.Fatalf("cooldown = %v, want >= %v (long account-level cooldown)", got, accountErrorCooldown)
	}
	low, _ := db.RouteMember.GetByID(lowMember)
	if low.FailCount != 0 || low.CooldownUntil != nil {
		t.Fatalf("healthy member should stay clean: %+v", low)
	}
}

func TestPlainTextInsufficientAccountBalanceFailsOverWithLongCooldown(t *testing.T) {
	// Production shape: new-api style upstream returns 403 with a plain-text
	// body "Insufficient account balance" (no structured error.code). It must
	// still classify as account_error so the walk skips the rest of the dead
	// channel's members and cools it down for 30 minutes.
	probe := response(http.StatusForbidden, "Insufficient account balance")
	if category, retryable := classifyForChannel(probe, domain.RetryConfig{}); category != "account_error" || !retryable {
		t.Fatalf("classifyForChannel = (%q, %v), want (account_error, true)", category, retryable)
	}
	if brief := errorBriefForAttempt(response(http.StatusForbidden, "Insufficient account balance"), http.StatusForbidden, "upstream_status_403"); brief != "account_error" {
		t.Fatalf("errorBriefForAttempt = %q, want account_error", brief)
	}

	upstream := &queuedRelay{results: []*relay.Result{
		response(http.StatusForbidden, "Insufficient account balance"),
		response(http.StatusOK, `{"ok":true}`),
	}}
	service, db, highMember, lowMember := setupProxy(t, upstream)
	highRow, _ := db.RouteMember.GetByID(highMember)
	sibling, err := db.RouteMember.Create(&domain.RouteMember{
		RouteID: highRow.RouteID, ChannelID: highRow.ChannelID, GroupName: "alt", Priority: 19, Weight: 100, Enabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	result := service.ChatCompletions(context.Background(), Request{RequestID: "req-plain-balance", Model: "model", Body: []byte(`{"model":"model"}`)})
	defer result.Body.Close()
	if result.Err != nil || result.StatusCode != http.StatusOK {
		t.Fatalf("unexpected result: %+v", result)
	}
	if len(upstream.calls) != 2 || !strings.Contains(upstream.calls[0], "high.example") || !strings.Contains(upstream.calls[1], "low.example") {
		t.Fatalf("expected one attempt per channel, got %#v", upstream.calls)
	}
	high, _ := db.RouteMember.GetByID(highMember)
	if high.CooldownUntil == nil {
		t.Fatalf("plain-text account balance error did not cool the member down: %+v", high)
	}
	sib, _ := db.RouteMember.GetByID(sibling)
	if sib.CooldownUntil == nil {
		t.Fatalf("account_error must cool the whole channel, sibling should be cooled too: %+v", sib)
	}
	low, _ := db.RouteMember.GetByID(lowMember)
	if low.FailCount != 0 || low.CooldownUntil != nil {
		t.Fatalf("healthy member should stay clean: %+v", low)
	}
}

// A channel that only serves streaming answers a non-stream request with 400.
// Retrying that on the next channel is what makes the caller's request succeed;
// treating it like a malformed body leaves the caller with an error the gateway
// could have avoided. Matched conservatively so genuine 400s still surface.
func TestClassifyForChannelFailsOverOnStreamOnlyRejection(t *testing.T) {
	cases := []struct {
		body string
		want bool
	}{
		{`{"code":11101,"msg":"Non-stream chat request is currently not supported"}`, true},
		{`{"error":{"message":"This model only supports streaming. Please enable stream."}}`, true},
		{`{"message":"该渠道仅支持流式请求，请开启流式"}`, true},
		{`{"error":{"message":"invalid request body: messages is required"}}`, false},
		{`{"error":{"message":"unsupported parameter: temperature"}}`, false},
	}
	for _, tc := range cases {
		category, retryable := classifyForChannel(response(http.StatusBadRequest, tc.body), domain.RetryConfig{})
		if retryable != tc.want {
			t.Errorf("classifyForChannel(%q) retryable = %v, want %v", tc.body, retryable, tc.want)
		}
		if tc.want && category != "stream_only_channel" {
			t.Errorf("classifyForChannel(%q) category = %q, want stream_only_channel", tc.body, category)
		}
	}
}
