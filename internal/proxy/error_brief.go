package proxy

import (
	"encoding/json"
	"regexp"
	"strings"
	"unicode"

	"github.com/lan/meta-gateway/internal/relay"
)

// errorBriefMaxRunes bounds the fallback error summary written to
// proxy_logs.error_brief so log rows stay compact and listable.
const errorBriefMaxRunes = 120

var htmlTagPattern = regexp.MustCompile(`<[^>]*>`)

// errorBriefForAttempt picks the short label stored in proxy_logs.error_brief.
// Retryable/transport failures keep their classification category; non-retryable
// 4xx responses used to leave error_brief empty even though error_detail had a
// readable message, so fall back to a sanitized summary of the detail.
func errorBriefForAttempt(result *relay.Result, status int, category string) string {
	if result == nil {
		return ""
	}
	if result.Err != nil || isRetryableStatus(result.StatusCode) || category == "refresh_retry" {
		return category
	}
	if status < 400 {
		return ""
	}
	if category != "" && !strings.HasPrefix(category, "upstream_status_") {
		return category
	}
	return fallbackErrorBrief(attemptErrorDetail(result))
}

// fallbackErrorBrief derives a compact, human-readable summary from an upstream
// error body. It prefers the JSON error.message field, strips HTML tags and
// control characters, collapses whitespace and truncates to 120 runes.
func fallbackErrorBrief(detail string) string {
	detail = strings.TrimSpace(detail)
	if detail == "" {
		return ""
	}
	if message := jsonErrorMessage(detail); message != "" {
		detail = message
	}
	detail = sanitizeErrorBriefText(detail)
	if detail == "" {
		return ""
	}
	if mapped := classifyErrorBriefText(detail); mapped != "" {
		return mapped
	}
	return truncateRunes(detail, errorBriefMaxRunes)
}

func jsonErrorMessage(detail string) string {
	if !strings.HasPrefix(detail, "{") {
		return ""
	}
	var body struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal([]byte(detail), &body); err != nil {
		return ""
	}
	if msg := strings.TrimSpace(body.Error.Message); msg != "" {
		return msg
	}
	return strings.TrimSpace(body.Message)
}

func sanitizeErrorBriefText(text string) string {
	text = htmlTagPattern.ReplaceAllString(text, " ")
	var b strings.Builder
	for _, r := range text {
		switch {
		case r == '\n' || r == '\r' || r == '\t':
			b.WriteRune(' ')
		case unicode.IsControl(r):
			// drop control characters
		default:
			b.WriteRune(r)
		}
	}
	return strings.Join(strings.Fields(b.String()), " ")
}

func classifyErrorBriefText(text string) string {
	lower := strings.ToLower(text)
	patterns := []struct {
		category string
		needles  []string
	}{
		{"upstream_probe_blocked", []string{
			"anti_probe_blocked", "anti-probe", "probe_blocked", "probe blocked",
			"反测活", "测活关键词", "测活拦截",
		}},
		{"account_error", []string{
			"insufficient_quota", "insufficient quota", "quota exceeded", "credit balance",
			"insufficient balance", "insufficient account balance", "insufficient credit",
			"insufficient funds", "credit limit", "out of credits",
			"billing", "余额不足", "额度已用完", "额度用完", "欠费",
		}},
		{"modality_rejected", []string{
			"text-only", "text only", "only supports text", "supports text input only", "text input only",
			"不支持图片", "不支持音频", "不支持文件", "仅支持文本", "仅支持文字",
		}},
		{"content_blocked", []string{
			"content_filter", "content policy", "内容审核", "内容违规", "敏感内容",
		}},
		{"model_not_found", []string{
			"model_not_found", "未知模型", "模型不存在", "不支持该模型", "unknown model",
			"no such model", "is not available for this group", "does not exist",
		}},
	}
	for _, p := range patterns {
		for _, needle := range p.needles {
			if strings.Contains(lower, needle) {
				return p.category
			}
		}
	}
	return ""
}

func truncateRunes(text string, max int) string {
	runes := []rune(text)
	if len(runes) <= max {
		return text
	}
	if max <= 1 {
		return string(runes[:max])
	}
	return string(runes[:max-1]) + "…"
}
