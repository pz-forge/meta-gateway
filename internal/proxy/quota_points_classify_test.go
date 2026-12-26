package proxy

import (
	"io"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
)

// An exhausted prepaid point balance is the channel's account running dry, not the
// caller's request. Production showed one request trying three members of the same
// channel in a row, each dying on "7天免费点数不足以支持本次请求，请等待当前额度窗口结束"
// before failover finally moved on: the text matched no account-level marker, so the
// channel was never cooled and its remaining keys were walked one by one.
func TestExhaustedPointsAreAccountLevel(t *testing.T) {
	cases := []string{
		"7天免费点数不足以支持本次请求，请等待当前额度窗口结束",
		`{"error":{"message":"7天免费点数不足以支持本次请求，请等待当前额度窗口结束","type":"new_api_error"}}`,
		"您的积分不足，请充值后使用",
		"当前点数已用完",
		"本周点数已用尽",
	}
	for _, text := range cases {
		if !isAccountLevelError(403, text) {
			t.Errorf("isAccountLevelError(%q) = false, want true", text)
		}
	}
}

// Guard against over-matching: a per-request speed limit stays a request-level
// failure even when it is phrased around a quota window, otherwise a healthy
// channel earns a 30 minute cooldown for someone else's burst.
func TestThrottleTextIsNotAccountLevel(t *testing.T) {
	cases := []string{
		"请求过于频繁，请稍后再试",
		"rate limit exceeded, please retry later",
		"Too Many Requests",
		"当前额度窗口内访问过快，请稍后重试",
	}
	for _, text := range cases {
		if isAccountLevelError(429, text) {
			t.Errorf("isAccountLevelError(%q) = true, want false", text)
		}
	}
}

// Non-4xx statuses never reach the marker table, and unrelated 4xx texts stay
// untouched.
func TestPointsMarkersRespectStatusAndText(t *testing.T) {
	if isAccountLevelError(200, "点数不足") {
		t.Error("200 classified as account level")
	}
	if isAccountLevelError(500, "点数不足") {
		t.Error("500 classified as account level")
	}
	if isAccountLevelError(400, "messages: field required") {
		t.Error("unrelated 400 classified as account level")
	}
}

// The end-to-end classification is what actually drives failover and the channel
// cooldown, so pin it too.
func TestClassifyExhaustedPointsFailsOver(t *testing.T) {
	result := &relay.Result{
		StatusCode: 403,
		Body: io.NopCloser(strings.NewReader(
			`{"error":{"message":"7天免费点数不足以支持本次请求，请等待当前额度窗口结束"}}`)),
	}
	category, retryable := classifyForChannel(result, domain.RetryConfig{})
	if category != "account_error" || !retryable {
		t.Fatalf("classify = (%q, %v), want (account_error, true)", category, retryable)
	}
}
