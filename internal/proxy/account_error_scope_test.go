package proxy

import "testing"

// Production strings, verbatim (truncated where the upstream appends ids), for
// the three 403s that made this change necessary. The banned account is dead
// for every model on the channel; the balance shortfalls only condemn the
// request that could not be afforded.
func TestAccountErrorCooldownScope(t *testing.T) {
	cases := []struct {
		name   string
		status int
		text   string
		wide   bool
	}{
		{
			name:   "banned account cools the whole channel",
			status: 403,
			text:   "user_relay_banned 您已被封禁，请联系管理员。 (request id: 20261226084810739124324)",
			wide:   true,
		},
		{
			name:   "suspended account cools the whole channel",
			status: 403,
			text:   `{"error":{"message":"This account has been suspended.","type":"invalid_request_error"}}`,
			wide:   true,
		},
		{
			name:   "not linked cools the whole channel",
			status: 403,
			text:   "link_required Please link your account to continue",
			wide:   true,
		},
		{
			name:   "shortfall with credit left only retires the variant",
			status: 403,
			text:   "insufficient_user_quota 预扣费额度失败, 用户剩余额度: ＄0.010318, 需要预扣费额度: ＄0.113270 (request id: 20261226084810739124324)",
			wide:   false,
		},
		{
			name:   "shortfall with positive english balance only retires the variant",
			status: 403,
			text:   "insufficient_user_quota Insufficient user quota, remaining: $0.0042, required: $0.0210",
			wide:   false,
		},
		{
			name:   "drained balance cools the whole channel",
			status: 403,
			text:   "insufficient_user_quota 预扣费额度失败, 用户剩余额度: ＄-0.000496 (request id: 20261226084810739124324)",
			wide:   true,
		},
		{
			name:   "negative english balance cools the whole channel",
			status: 403,
			text:   "insufficient_user_quota Insufficient user quota, remaining quota: $-0.000496",
			wide:   true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := accountErrorCoolsChannel(tc.status, tc.text); got != tc.wide {
				t.Fatalf("cools whole channel = %v, want %v", got, tc.wide)
			}
		})
	}
}

// The wording marker must not swallow speed limits: a 429 that mentions quota
// is still a throttle, and the throttle path already has its own cooldown.
func TestQuotaShortfallIgnoresThrottleWording(t *testing.T) {
	for _, text := range []string{
		"rate limit reached for requests per minute (RPM), quota resets in 12s",
		"429 Too Many Requests: tokens per minute exceeded",
	} {
		if accountErrorCoolsChannel(429, text) != true {
			t.Fatalf("throttle text %q changed the account-error scope", text)
		}
	}
}

// A plain "quota" mention in a 4xx body without a balance still has to be
// treated as a shortfall rather than silently ignored.
func TestQuotaShortfallMarkers(t *testing.T) {
	for _, text := range []string{
		"You exceeded your current quota, please check your plan and billing details.",
		"insufficient_quota",
		"余额不足，请充值",
		"剩余额度已用尽",
	} {
		if !isQuotaShortfallError(403, text) {
			t.Fatalf("text %q should be a quota shortfall", text)
		}
	}
	for _, text := range []string{"", "invalid api key", "您已被封禁"} {
		if isQuotaShortfallError(403, text) {
			t.Fatalf("text %q must not be a quota shortfall", text)
		}
	}
}
