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
