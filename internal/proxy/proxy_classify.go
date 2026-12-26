// Package proxy orchestrates routing, retries, upstream relay, and attempt logs.
package proxy

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/lan/meta-gateway/internal/adapters"
	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/textclip"
)

// UpstreamRequestIDLimit caps the upstream-supplied X-Request-Id the same way
// requestIDLimit caps the client-supplied one: the header is persisted per
// attempt (proxy_logs.upstream_request_id) and echoed back to clients, and an
// upstream response header can be up to the HTTP client's ~10 MiB header
// budget, so one misbehaving upstream could otherwise bloat every attempt row
// and put arbitrary bytes into our responses.
const UpstreamRequestIDLimit = 128

// SanitizeUpstreamRequestID returns the upstream X-Request-Id clipped to
// UpstreamRequestIDLimit bytes on a rune boundary when it is printable ASCII;
// anything else (empty, non-ASCII, control characters) is rejected with "".
func SanitizeUpstreamRequestID(raw string) string {
	value := strings.TrimSpace(raw)
	if value == "" {
		return ""
	}
	value, _ = textclip.Bytes(value, UpstreamRequestIDLimit)
	for i := 0; i < len(value); i++ {
		if c := value[i]; c < 0x21 || c > 0x7e {
			return ""
		}
	}
	return value
}

// upstreamRequestID reads the upstream x-request-id header for the attempt.
// A nil result header (adapter-local failures) yields an empty string.
func upstreamRequestID(result *relay.Result) string {
	if result == nil || result.Header == nil {
		return ""
	}
	return SanitizeUpstreamRequestID(result.Header.Get("X-Request-Id"))
}

// classifyForChannel is classify plus the channel's retry_config: custom
// status codes and error-text patterns can make a non-default failure
// retryable (or keep a default one retryable).
func adapterErrorStatus(err error, fallback int) int {
	switch {
	case errors.Is(err, adapters.ErrUnsupportedPath), errors.Is(err, adapters.ErrUnsupportedFeature):
		return http.StatusNotImplemented
	case errors.Is(err, adapters.ErrContentBlocked):
		return http.StatusBadRequest
	default:
		return fallback
	}
}

func adapterErrorCategory(err error) string {
	switch {
	case errors.Is(err, adapters.ErrInvalidURL):
		return "invalid_url"
	case errors.Is(err, adapters.ErrUnsupportedPath):
		return "unsupported_path"
	case errors.Is(err, adapters.ErrUnsupportedFeature):
		return "unsupported_feature"
	case errors.Is(err, adapters.ErrContentBlocked):
		return "content_blocked"
	default:
		return "adapter_request"
	}
}

func isAdapterError(err error) bool {
	return errors.Is(err, adapters.ErrInvalidURL) ||
		errors.Is(err, adapters.ErrUnsupportedPath) ||
		errors.Is(err, adapters.ErrUnsupportedFeature) ||
		errors.Is(err, adapters.ErrContentBlocked)
}

// isLocalFailure identifies errors produced by gateway-side validation or
// response shaping. They must not poison upstream key/channel health metrics.
func isLocalFailure(err error) bool {
	return isAdapterError(err) || errors.Is(err, ErrResponseTooLarge)
}

func classifyForChannel(result *relay.Result, cfg domain.RetryConfig) (string, bool) {
	if result.Err != nil {
		if errors.Is(result.Err, context.Canceled) || errors.Is(result.Err, context.DeadlineExceeded) {
			return "cancelled", false
		}
		switch {
		case errors.Is(result.Err, ErrResponseTooLarge):
			return "response_too_large", false
		case errors.Is(result.Err, ErrEmptyCompletion):
			return "empty_response", true
		case errors.Is(result.Err, ErrDuplicateReasoning):
			return "duplicate_reasoning", true
		case errors.Is(result.Err, ErrStreamTruncated):
			return "stream_interrupted", true
		case errors.Is(result.Err, adapters.ErrInvalidURL):
			return "invalid_url", false
		case errors.Is(result.Err, adapters.ErrUnsupportedPath):
			return "unsupported_path", false
		case errors.Is(result.Err, adapters.ErrUnsupportedFeature):
			return "unsupported_feature", false
		case errors.Is(result.Err, adapters.ErrContentBlocked):
			return "content_blocked", false
		}
		// Transport errors stay retryable; patterns may add text-matched cases.
		if isRetryableForChannel(0, result.Err.Error(), cfg) {
			return "transport", true
		}
		return "transport", true
	}
	category := fmt.Sprintf("upstream_status_%d", result.StatusCode)
	text := upstreamErrorText(result)
	if isProbeBlockedError(result.StatusCode, text) {
		return "upstream_probe_blocked", true
	}
	if isStreamOnlyRejection(text) {
		return "stream_only_channel", true
	}
	if isAccountLevelError(result.StatusCode, text) {
		return "account_error", true
	}
	if isRetryableForChannel(result.StatusCode, text, cfg) {
		return category, true
	}
	return category, false
}

// accountErrorCooldown is how long a channel is cooled down after an
// account-level failure (out of quota/balance, account not linked, suspended).
// Such failures do not heal on the next request, so the default 30s cooldown
// would just keep hammering a dead account; half an hour gives the operator
// time to top up / relink without permanently disabling the channel.
const accountErrorCooldown = 30 * time.Minute

// isAccountLevelError reports whether an upstream 4xx is about the upstream
// ACCOUNT rather than the request: out of quota/balance (new-api's
// insufficient_user_quota / 预扣费额度失败, OpenAI's insufficient_quota, …),
// account not linked (link_required), suspended/disabled. These are permanent
// for the channel until someone fixes the account, so the walk treats them as
// retryable (fail over to the next candidate immediately) and cools the whole
// channel down for accountErrorCooldown.
func isAccountLevelError(status int, text string) bool {
	if status < 400 || status > 499 {
		return false
	}
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	for _, marker := range []string{
		"insufficient_quota", "insufficient quota", "insufficient_user_quota",
		"insufficient balance", "insufficient account balance",
		"insufficient credit", "insufficient funds", "out of credits",
		"credit limit",
		"quota exceeded", "quota_exceeded",
		"exceeded your current quota", "billing hard limit",
		"credit balance is too low", "余额不足", "额度不足", "额度已用尽",
		"预扣费额度失败", "免费请求额度", "free request quota",
		"link_required", "account suspended", "account disabled",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	// Word-order variants ("Insufficient account balance" — seen in production
	// as a plain-text 403 from a new-api style upstream) are not covered by the
	// fixed phrases above: an "insufficient" complaint paired with a
	// balance/credit/funds/quota noun is the same dead-account signal.
	if strings.Contains(lower, "insufficient") &&
		(strings.Contains(lower, "balance") || strings.Contains(lower, "credit") ||
			strings.Contains(lower, "funds") || strings.Contains(lower, "quota")) {
		return true
	}
	// Prepaid point balances. A new-api style relay answers 403 with
	// "7天免费点数不足以支持本次请求，请等待当前额度窗口结束" once the account's points
	// for the current window are spent. Like a ban, the empty balance belongs to
	// the channel's account, not to the caller, and every key of that channel
	// drains together — production showed a single request trying three members of
	// the same channel back to back, each dying on that same line before failover
	// finally moved on.
	//
	// Throttling wording is excluded: "请求过于频繁" is a per-window speed limit that
	// the retry-after path already handles, and cooling a whole channel for it
	// would drop a healthy channel for no reason.
	if !isThrottleText(lower) &&
		(strings.Contains(lower, "点数不足") || strings.Contains(lower, "积分不足") ||
			strings.Contains(lower, "点数已用完") || strings.Contains(lower, "点数已用尽")) {
		return true
	}
	// Banned relay accounts. A new-api style upstream answers 403 with
	// {"error":{"code":"user_relay_banned","message":"您已被封禁，请联系管理员。"}}
	// when the account our channel authenticates with has been banned upstream.
	// That is the channel's credential, not the caller's request, so it has to
	// fail over and cool the channel instead of being passed through as a
	// client error — production was handing users "您已被封禁" for a ban they
	// had nothing to do with, and kept routing to the dead account.
	if strings.Contains(lower, "relay_banned") {
		return true
	}
	if strings.Contains(lower, "banned") &&
		(strings.Contains(lower, "account") || strings.Contains(lower, "user") ||
			strings.Contains(lower, "relay") || strings.Contains(lower, "key")) {
		return true
	}
	if strings.Contains(lower, "封禁") &&
		(strings.Contains(lower, "您") || strings.Contains(lower, "账号") ||
			strings.Contains(lower, "帐号") || strings.Contains(lower, "用户")) {
		return true
	}
	return false
}

// isQuotaShortfallError reports whether an account-level 4xx is a balance
// shortfall (the account has some credit left, just not enough for this
// request) rather than a permanent verdict on the account.
//
// The distinction matters for the cooldown scope. A ban/suspension makes every
// model on the channel fail, so cooling the whole channel is right. A
// shortfall is priced per request: production channel 12 held $0.010318 and
// refused a $0.113270 request, while its deepseek/claude variants cost far
// less than the remaining balance. Cooling the whole channel for 30m dropped
// those usable models every time a single expensive probe failed.
func isQuotaShortfallError(status int, text string) bool {
	if status < 400 || status > 499 {
		return false
	}
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" || isThrottleText(lower) {
		return false
	}
	for _, marker := range []string{
		"insufficient_quota", "insufficient quota", "insufficient_user_quota",
		"insufficient balance", "insufficient account balance",
		"insufficient credit", "insufficient funds", "out of credits",
		"credit limit", "credit balance is too low",
		"quota exceeded", "quota_exceeded", "exceeded your current quota",
		"billing hard limit",
		"余额不足", "额度不足", "额度已用尽", "预扣费额度失败",
		"点数不足", "积分不足", "点数已用完", "点数已用尽",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	if strings.Contains(lower, "insufficient") &&
		(strings.Contains(lower, "balance") || strings.Contains(lower, "credit") ||
			strings.Contains(lower, "funds") || strings.Contains(lower, "quota")) {
		return true
	}
	return false
}

// hasNegativeBalance reports whether the upstream spelled out a balance at or
// below zero ("remaining quota: ＄-0.000496"). Then nothing on the channel can
// be afforded, so the shortfall really is channel-wide no matter how cheap the
// model is; only a positive remainder leaves room for the cheaper variants.
func hasNegativeBalance(text string) bool {
	normalized := strings.NewReplacer("＄", "$", "−", "-", "－", "-").Replace(text)
	lower := strings.ToLower(normalized)
	for _, marker := range []string{
		"$-", "$ -",
		"余额: -", "余额:-", "额度: -", "额度:-",
		"balance: -", "balance:-", "quota: -", "quota:-",
		"remaining: -", "remaining:-",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	// "剩余额度: ＄-0.000496" normalises to "$-0.000496"; the marker list above
	// covers the "$-" prefix, so a bare negative number after a balance noun is
	// also checked here to catch spacers.
	for _, noun := range []string{"余额", "额度", "balance", "quota", "credit"} {
		idx := 0
		for {
			pos := strings.Index(lower[idx:], noun)
			if pos < 0 {
				break
			}
			tail := lower[idx+pos+len(noun):]
			if len(tail) > 16 {
				tail = tail[:16]
			}
			if strings.Contains(tail, "-") && strings.ContainsAny(tail, "0123456789") {
				return true
			}
			idx += pos + len(noun)
		}
	}
	return false
}

// hasPositiveBalance reports whether the upstream spelled out a remaining
// amount above zero ("用户剩余额度: ＄0.010318", "remaining: $0.0042"). It has to
// be explicit: a bare "Insufficient account balance" says the account is out of
// money, not that this particular request was merely too expensive.
func hasPositiveBalance(text string) bool {
	normalized := strings.NewReplacer("＄", "$", "−", "-", "－", "-").Replace(text)
	lower := strings.ToLower(normalized)
	for _, noun := range []string{"余额", "额度", "balance", "quota", "credit", "remaining"} {
		idx := 0
		for {
			pos := strings.Index(lower[idx:], noun)
			if pos < 0 {
				break
			}
			tail := lower[idx+pos+len(noun):]
			if len(tail) > 24 {
				tail = tail[:24]
			}
			if dollar := strings.Index(tail, "$"); dollar >= 0 && dollar+1 < len(tail) {
				rest := tail[dollar+1:]
				digits := 0
				for _, r := range rest {
					if r >= '0' && r <= '9' {
						digits++
						continue
					}
					if r == '.' && digits > 0 {
						continue
					}
					break
				}
				if digits > 0 && !strings.HasPrefix(strings.TrimLeft(rest, " "), "-") {
					return true
				}
			}
			idx += pos + len(noun)
		}
	}
	return false
}

// accountErrorCoolsChannel reports whether an account-level failure must cool
// the whole channel or only the (member, model) pair that hit it. Permanent
// verdicts (banned, suspended, not linked) and a drained balance belong to the
// whole account; only a shortfall that spells out a remaining balance above
// zero is priced per request, and only then do the channel's cheaper models
// stay out of reach of the freeze.
func accountErrorCoolsChannel(status int, text string) bool {
	if !isQuotaShortfallError(status, text) {
		return true
	}
	if hasNegativeBalance(text) || !hasPositiveBalance(text) {
		return true
	}
	return false
}

// isThrottleText reports per-request speed-limit wording. Those belong to a single
// request and are answered with a short retry-after, so they must never be read as
// an account-level verdict even when the upstream phrases them as a quota window.
func isThrottleText(lower string) bool {
	for _, marker := range []string{
		"请求过于频繁", "请求太频繁", "频率限制", "访问过快",
		"rate limit", "rate_limit", "too many requests", "throttl",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// isProbeBlockedError reports whether the upstream rejected the request because
// its anti-probe guard flagged the message text (short probe-like prompts such
// as "ping"/"hi"). The block is specific to the request payload rather than the
// channel's account, so the walk fails over to another channel without cooling
// or disabling this one.
func isProbeBlockedError(status int, text string) bool {
	if status < 400 || status > 499 {
		return false
	}
	return domain.IsProbeBlockedText(text)
}

// modelNotFoundText returns the error text used for model-not-found
// detection: the OpenAI-style error.code (e.g. model_not_found) joined with
// the message, so both structured codes and free-text messages match.
func modelNotFoundText(result *relay.Result) string {
	if result == nil || result.Body == nil {
		return ""
	}
	raw, err := io.ReadAll(io.LimitReader(result.Body, 64<<10))
	_ = result.Body.Close()
	result.Body = io.NopCloser(bytes.NewReader(raw))
	if err != nil {
		return ""
	}
	var payload struct {
		Error struct {
			Message string `json:"message"`
			Code    string `json:"code"`
			Type    string `json:"type"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return string(raw)
	}
	if payload.Error.Code != "" {
		return payload.Error.Code + " " + payload.Error.Message
	}
	if payload.Error.Message != "" {
		return payload.Error.Message
	}
	return payload.Message
}

// isModelNotFoundError reports whether the upstream said this model does not
// exist (OpenAI code/type identifiers plus common message shapes). Mirror of
// the identifiers used by CLIProxyAPI's isModelNotFoundIdentifier: codes like
// model_not_found / unknown_model / model_does_not_exist and messages like
// "no such model X" / "unknown model X".
func isModelNotFoundError(status int, text string) bool {
	if status < 400 || status > 499 {
		return false
	}
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	normalized := strings.NewReplacer("-", "_", " ", "_").Replace(lower)
	for _, marker := range []string{
		"model_not_found", "model_not_found_error", "unknown_model",
		"model_does_not_exist", "model_not_exist",
	} {
		if strings.Contains(normalized, marker) {
			return true
		}
	}
	for _, prefix := range []string{"no such model", "unknown model"} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	// Free-text variants seen from new-api/one-api gateways and other upstreams:
	// "Model X is not available for this group", Russian "Неизвестная модель X",
	// Chinese "模型不存在" / "未知模型", and OpenAI's long-form "does not exist
	// or you do not have access to it".
	for _, marker := range []string{
		"is not available for this group", "is not available in this group",
		"does not exist or you do not have access", "model does not exist",
		"неизвестная модель", "модель не найдена",
		"未知模型", "模型不存在", "不存在的模型", "模型未找到",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// isStreamOnlyRejection reports whether an upstream 4xx error says this channel
// cannot serve a non-stream request, i.e. the request is fine and another
// channel could serve it.
//
// Without this, such a 400 is treated like a malformed client request: not
// retryable, no failover, and the caller eats an error that the next channel
// would have answered. Production hit exactly this — a relay answering
// `{"code":11101,"msg":"Non-stream chat request is currently not supported"}`
// with 400, three failed requests in six hours, every one of them serviceable
// by another channel.
//
// Matching stays conservative: only phrases that explicitly say streaming is
// required (or non-stream is unsupported) count, so a real 400 about the body
// is still returned to the caller instead of being retried everywhere.
func isStreamOnlyRejection(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	for _, marker := range []string{
		"non-stream chat request is currently not supported",
		"non-stream chat is not supported",
		"non-stream request is not supported",
		"non-stream is not supported",
		"nonstream is not supported",
		"does not support non-stream",
		"doesn't support non-stream",
		"only supports streaming",
		"only support streaming",
		"stream is required",
		"streaming is required",
		"stream must be enabled",
		"please enable stream",
		"please set stream to true",
		"must set stream",
		"requires stream=true",
		"不支持非流式", "不支持非流", "仅支持流式", "只支持流式", "只能流式",
		"请开启流式", "请使用流式", "需要使用流式", "必须使用流式",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// isTextOnlyRejection reports whether an upstream 4xx error says the model only
// accepts text input. Matching is deliberately conservative: we only learn
// "text-only" from messages that state it outright, so a model that rejects
// one modality (e.g. audio) is not wrongly narrowed for the others.
func isTextOnlyRejection(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	for _, marker := range []string{
		"is text-only", "text-only model", "text only model", "only supports text",
		"supports text only", "supports only text", "only supports text input",
		"text input only", "accepts text input only", "supports text input only",
		"unsupported input or output modalities", "unsupported input or output modality",
		"不支持多模态", "仅支持文本", "只支持文本", "仅支持纯文本", "仅支持文本输入",
		"只接受文本", "只能处理文本", "仅支持文字",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

const maxRetryHintCooldown = 10 * time.Minute

var (
	retryHintEnglishAfter = regexp.MustCompile(`(?i)(?:retry|try again|reset|wait)\s*(?:after|in|for)?\s*(\d+)\s*(s|sec|secs|second|seconds|m|min|mins|minute|minutes)\b`)
	retryHintZhAfter      = regexp.MustCompile(`(\d+)\s*(秒|秒钟|分钟)\s*(?:后|再)`)
	retryHintZhWindow     = regexp.MustCompile(`(\d+)\s*(秒|秒钟|分钟)\s*内`)
)

// retryHintFromText extracts a cool-down hint from a free-text rate-limit
// message, e.g. "请 2 秒后重试", "1分钟内最多请求10次", "60 秒内最多 15 次",
// "retry after 5 seconds". Returns 0 when no hint is found. The result is
// clamped to [1s, 10m] so a weird message cannot park a channel for a day.
func retryHintFromText(text string) time.Duration {
	if strings.TrimSpace(text) == "" {
		return 0
	}
	best := time.Duration(0)
	consider := func(d time.Duration) {
		if d > best {
			best = d
		}
	}
	unitDuration := func(unit string) time.Duration {
		switch strings.ToLower(unit) {
		case "m", "min", "mins", "minute", "minutes", "分钟":
			return time.Minute
		default:
			return time.Second
		}
	}
	for _, m := range retryHintEnglishAfter.FindAllStringSubmatch(text, -1) {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			consider(time.Duration(n) * unitDuration(m[2]))
		}
	}
	for _, m := range retryHintZhAfter.FindAllStringSubmatch(text, -1) {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			consider(time.Duration(n) * unitDuration(m[2]))
		}
	}
	for _, m := range retryHintZhWindow.FindAllStringSubmatch(text, -1) {
		if n, err := strconv.Atoi(m[1]); err == nil && n > 0 {
			consider(time.Duration(n) * unitDuration(m[2]))
		}
	}
	if best <= 0 {
		return 0
	}
	if best < time.Second {
		best = time.Second
	}
	if best > maxRetryHintCooldown {
		best = maxRetryHintCooldown
	}
	return best
}

// isCapacitySaturationError reports whether a 429 message says the upstream's
// shared group/key capacity is saturated. Such messages carry no wait window,
// so retryHintFromText finds no hint, yet the refusal belongs to the shared
// upstream group rather than one model variant: production channel 38 answers
// `{"error":{"code":"model_capacity_exceeded","message":"The upstream capacity
// for the current group is saturated. Please try again later."}}` and new-api
// returns "当前分组上游负载已饱和，请稍后再试". Cooling only the hit member would
// send the failover walk into a sibling variant on the same saturated channel.
func isCapacitySaturationError(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	for _, marker := range []string{
		"model_capacity_exceeded",
		"capacity for the current group is saturated",
		"当前分组上游负载已饱和",
		"分组上游负载已饱和",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// upstreamErrorText extracts the upstream error message from a non-2xx relay
// result body (OpenAI-style {error:{message}}), for error-pattern matching.
// The body is restored after reading so the client still receives it.
func upstreamErrorText(result *relay.Result) string {
	if result == nil || result.Body == nil || result.StatusCode >= 200 && result.StatusCode < 300 {
		return ""
	}
	raw, err := io.ReadAll(io.LimitReader(result.Body, 64<<10))
	// Close the live upstream body before swapping in the replay buffer so the
	// connection returns to the pool.
	_ = result.Body.Close()
	// Restore the body for downstream consumers.
	result.Body = io.NopCloser(bytes.NewReader(raw))
	if err != nil {
		return ""
	}
	var payload struct {
		Error   json.RawMessage `json:"error"`
		Message string          `json:"message"`
		Msg     string          `json:"msg"`
		Detail  string          `json:"detail"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return string(raw)
	}
	// Join code/type with the message so structured identifiers like
	// insufficient_user_quota or link_required match as well as free text.
	parts := make([]string, 0, 6)
	// Every error shape has to reach the classifiers. OpenAI-compatible upstreams
	// nest under error{}; many relays put a bare string there instead, and a fair
	// number answer with top-level msg/detail. Reading only error.message made
	// those upstreams invisible to account-level and retry classification —
	// production had a relay answering 400 with
	// {"code":11101,"msg":"Non-stream chat request is currently not supported"},
	// where the extracted text was empty and the reason was lost entirely.
	if len(payload.Error) > 0 {
		var obj struct {
			Message string `json:"message"`
			Code    string `json:"code"`
			Type    string `json:"type"`
		}
		if err := json.Unmarshal(payload.Error, &obj); err == nil {
			parts = append(parts, obj.Code, obj.Type, obj.Message)
		} else {
			var bare string
			if err := json.Unmarshal(payload.Error, &bare); err == nil {
				parts = append(parts, bare)
			}
		}
	}
	parts = append(parts, payload.Message, payload.Msg, payload.Detail)
	kept := parts[:0]
	for _, part := range parts {
		if part != "" {
			kept = append(kept, part)
		}
	}
	return strings.Join(kept, " ")
}

func isRetryableStatus(status int) bool {
	// AxonHub default set: 429 (rate limit) and 5xx (transient upstream
	// failures) are retryable. Other 4xx are NOT retried by default — a bad
	// request (auth, missing model, malformed payload) will not heal by
	// failing over. Channels can opt into additional codes/patterns via
	// retry_config.
	switch status {
	case http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusInternalServerError,
		http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout,
		// Cloudflare origin-down / overload codes.
		528, 529, 530:
		return true
	default:
		return status >= 500 && status < 600
	}
}

// isRetryableForChannel adds the channel's retry_config on top of the
// global default set (mirrors AxonHub retry.go): custom status codes and
// error-message patterns (substring or regex). Regex patterns arrive
// pre-compiled from ParseRetryConfig; nil entries are skipped.
func isRetryableForChannel(status int, errMsg string, cfg domain.RetryConfig) bool {
	if isRetryableStatus(status) {
		return true
	}
	for _, code := range cfg.StatusCodes {
		if code == status {
			return true
		}
	}
	if errMsg == "" {
		return false
	}
	for i, pattern := range cfg.ErrorPatterns {
		if pattern.Pattern == "" {
			continue
		}
		if pattern.Regex {
			compiled := cfg.CompiledPatterns()
			if i < len(compiled) && compiled[i] != nil && compiled[i].MatchString(errMsg) {
				return true
			}
			continue
		}
		if strings.Contains(errMsg, pattern.Pattern) {
			return true
		}
	}
	return false
}

// maxRetryAfterCooldown bounds how far an upstream Retry-After may extend a
// cool-down.
const maxRetryAfterCooldown = 24 * time.Hour

// retryAfterCooldown extends the base cool-down with the upstream's Retry-After
// header when present (whole seconds or an HTTP-date). It never shrinks the base.
func retryAfterCooldown(header http.Header, now time.Time, base time.Duration) time.Duration {
	if header == nil {
		return base
	}
	value := strings.TrimSpace(header.Get("Retry-After"))
	if value == "" {
		return base
	}
	var penalty time.Duration
	if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
		// Clamp before converting: seconds * time.Second overflows int64 above
		// ~292 years, and a wrapped negative value would silently drop the hint.
		if seconds > int(maxRetryAfterCooldown/time.Second) {
			seconds = int(maxRetryAfterCooldown / time.Second)
		}
		penalty = time.Duration(seconds) * time.Second
	} else if when, err := http.ParseTime(value); err == nil {
		penalty = when.Sub(now)
	}
	// Cap the extension: an upstream sending a huge or far-future Retry-After
	// (buggy or hostile) must not park a member/channel in cooldown for days.
	// Matches the account-error escalation ceiling (24h).
	if penalty > maxRetryAfterCooldown {
		penalty = maxRetryAfterCooldown
	}
	if penalty > base {
		return penalty
	}
	return base
}

// isRequestShapedClientError reports whether a 4xx status is about the request
// body/shape rather than the upstream being unhealthy: the same request will be
// rejected the same way everywhere it is sent verbatim, so under the exhausted
// walk we move to the next candidate without cooling this member.
func isRequestShapedClientError(status int) bool {
	switch status {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge,
		http.StatusUnsupportedMediaType, http.StatusUnprocessableEntity:
		return true
	}
	return false
}

// requestShapedConsensusChannels is how many distinct channels must reject a
// request with the identical request-shaped 4xx text before the exhausted walk
// treats the request itself as the problem and stops early. Two channels can
// still diverge (a gateway may reject a parameter another accepts), so the bar
// sits at three distinct sites.
const requestShapedConsensusChannels = 3

// requestShapedErrorKey condenses an upstream request-shaped 4xx body into a
// stable comparison key: the JSON error message when present, HTML tags and
// control characters stripped, per-request ids removed, whitespace folded and
// lower-cased. An empty string means the body carried no comparable text and
// the rejection cannot be counted toward consensus.
func requestShapedErrorKey(status int, body []byte) string {
	if status == 0 || len(body) == 0 {
		return ""
	}
	detail := strings.TrimSpace(string(body))
	if detail == "" {
		return ""
	}
	if message := jsonErrorMessage(detail); message != "" {
		detail = message
	}
	detail = sanitizeErrorBriefText(detail)
	detail = stripVolatileErrorRefs(detail)
	detail = strings.ToLower(detail)
	if detail == "" {
		return ""
	}
	return strconv.Itoa(status) + "|" + truncateRunes(detail, 160)
}

// isConnectionPhaseTransportError reports whether a transport failure happened
// while establishing the connection (DNS, TCP dial, proxy CONNECT, TLS
// handshake) — before any HTTP request bytes reached the upstream. Such a
// failure says the whole site is unreachable, not just this model, so the
// exhausted walk may short-circuit the entire channel. Timeouts or read
// failures after the request was sent are not connection-phase: sibling models
// on the same site may still answer.
func isConnectionPhaseTransportError(err error) bool {
	if err == nil {
		return false
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var certErr *tls.CertificateVerificationError
	if errors.As(err, &certErr) {
		return true
	}
	var hostErr x509.HostnameError
	if errors.As(err, &hostErr) {
		return true
	}
	var unknownAuthority x509.UnknownAuthorityError
	if errors.As(err, &unknownAuthority) {
		return true
	}
	var recordErr tls.RecordHeaderError
	if errors.As(err, &recordErr) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "tls:") || strings.Contains(lower, "x509:") || strings.Contains(lower, "proxyconnect")
}

// isGatewayTimeoutStatus reports whether an HTTP status is a gateway-side
// "the upstream took too long" signal: 504, 522 (Cloudflare connection
// timeout) or 524 (Cloudflare "origin timed out after N seconds"). The
// upstream already burned the full attempt window before answering, so a
// sibling variant on the same channel sits behind the same origin and would
// burn it again.
func isGatewayTimeoutStatus(status int) bool {
	return status == http.StatusGatewayTimeout || status == 522 || status == 524
}

// exhaustFailoverChannelWide reports whether a failure in exhausted-walk mode
// speaks for the entire channel rather than just the member (channel × real
// model) that failed: an account-level error, the anti-probe block, a 401 auth
// failure, or a connection-phase transport failure. Everything else —
// 429/5xx/403/4xx/408, attempt timeouts, mid-stream deaths, empty answers,
// stream error frames, missing models — retires only this member and keeps
// walking the site's sibling variants before moving to the next site.
func exhaustFailoverChannelWide(result *relay.Result, category string) bool {
	switch category {
	case "account_error", "upstream_probe_blocked":
		return true
	}
	if result == nil {
		return false
	}
	if result.Err == nil {
		if result.StatusCode == http.StatusUnauthorized {
			return true
		}
		// A gateway timeout means the origin already consumed the entire
		// attempt window: every sibling on the channel points at the same
		// origin, so retire the whole site instead of paying the window again.
		return isGatewayTimeoutStatus(result.StatusCode)
	}
	return category == "transport" && isConnectionPhaseTransportError(result.Err)
}
