package proxy

import (
	"io"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

// A banned relay account is the channel's credential dying upstream, not the
// caller's fault. Production saw
// {"code":"user_relay_banned","msg":"您已被封禁，请联系管理员。"} eleven times on
// one channel in a day: the client was shown "您已被封禁" and the channel was
// never cooled, because the text matched no account-level marker.
func TestBannedRelayAccountIsAccountLevel(t *testing.T) {
	cases := []string{
		"user_relay_banned 您已被封禁，请联系管理员。",
		`{"error":{"code":"user_relay_banned","message":"您已被封禁，请联系管理员。"}}`,
		"账号已被封禁",
		"Your account has been banned",
		"this api key banned",
	}
	for _, text := range cases {
		if !isAccountLevelError(403, text) {
			t.Errorf("isAccountLevelError(%q) = false, want true", text)
		}
	}
}

// Guard against over-matching: a request-level complaint that merely contains
// "banned"/"封禁" must stay a client error, otherwise a healthy channel gets a
// 30 minute cooldown for someone else's prompt.
func TestBannedMarkersDoNotCatchRequestErrors(t *testing.T) {
	cases := []string{
		"content banned by safety policy",
		"this prompt is banned",
		"该内容因违规被封禁",
	}
	for _, text := range cases {
		if isAccountLevelError(400, text) {
			t.Errorf("isAccountLevelError(%q) = true, want false", text)
		}
	}
}

func TestClassifyBannedRelayAccountFailsOver(t *testing.T) {
	result := &relay.Result{
		StatusCode: 403,
		Body:       io.NopCloser(strings.NewReader(`{"error":{"code":"user_relay_banned","message":"您已被封禁，请联系管理员。"}}`)),
	}
	category, retryable := classifyForChannel(result, domain.RetryConfig{})
	if category != "account_error" || !retryable {
		t.Fatalf("classify = (%q, %v), want (account_error, true)", category, retryable)
	}
}
