package proxy

import (
	"net/http"
	"testing"
	"time"
)

func TestIsModelNotFoundErrorVariants(t *testing.T) {
	cases := []struct {
		name string
		text string
		want bool
	}{
		{"classic", `{"error":{"code":"model_not_found","message":"The model does not exist"}}`, true},
		{"group unavailable", `Model qwen3.8-flash is not available for this group`, true},
		{"russian unknown model", `Ошибка: Неизвестная модель deepseek-v4-pro`, true},
		{"chinese missing", `模型不存在: foo`, true},
		{"chinese unknown", `未知模型 bar`, true},
		{"openai long form", "The model `gpt-9` does not exist or you do not have access to it.", true},
		{"not a missing model", `该模型不支持图片/音频/文件输入 (model deepseek-v4.1-flash-1017 is text-only)`, false},
		{"upstream pool empty", `当前分组 default 下对于模型 x 无可用渠道`, false},
		{"unrelated", `invalid request`, false},
	}
	for _, tc := range cases {
		if got := isModelNotFoundError(http.StatusBadRequest, tc.text); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestIsTextOnlyRejection(t *testing.T) {
	positive := []string{
		`该模型不支持图片/音频/文件输入 (model deepseek-v4.1-flash-1017 is text-only)`,
		`model foo is text-only`,
		`this is a text-only model`,
		`该模型仅支持文本输入`,
		`不支持多模态输入`,
	}
	for _, text := range positive {
		if !isTextOnlyRejection(text) {
			t.Errorf("expected text-only rejection for %q", text)
		}
	}
	negative := []string{
		`invalid_request: model does not support image input`, // only one modality rejected: do not narrow
		`rate limit exceeded`,
		``,
	}
	for _, text := range negative {
		if isTextOnlyRejection(text) {
			t.Errorf("unexpected text-only rejection for %q", text)
		}
	}
}

func TestRetryHintFromText(t *testing.T) {
	cases := []struct {
		text string
		want time.Duration
	}{
		{`{"error":{"message":"请 2 秒后重试"}}`, 2 * time.Second},
		{`{"error":{"message":"您已达到请求数限制：1分钟内最多请求10次"}}`, time.Minute},
		{`请求过于频繁：60 秒内最多 15 次`, time.Minute},
		{`rate limited, retry after 5 seconds`, 5 * time.Second},
		{`try again in 2s`, 2 * time.Second},
		{`reset after 3 minutes`, 3 * time.Minute},
		{`请稍后再试`, 0},
		{``, 0},
		// Crazy hint is clamped.
		{`retry after 999 minutes`, 10 * time.Minute},
	}
	for _, tc := range cases {
		if got := retryHintFromText(tc.text); got != tc.want {
			t.Errorf("retryHintFromText(%q) = %v, want %v", tc.text, got, tc.want)
		}
	}
}

func TestIsCapacitySaturationError(t *testing.T) {
	cases := []struct {
		text string
		want bool
	}{
		{`model_capacity_exceeded The upstream capacity for the current group is saturated. Please try again later.`, true},
		{`api_limit system_error 当前分组上游负载已饱和，请稍后再试 (request id: 202612211412441234567890abcdef)`, true},
		{`THE UPSTREAM CAPACITY FOR THE CURRENT GROUP IS SATURATED`, true},
		{`分组上游负载已饱和`, true},
		{`Too Many Requests`, false},
		{`您已达到请求数限制：1分钟内最多请求10次`, false},
		{`insufficient_quota: You exceeded your current quota`, false},
		{`model is overloaded, retry in 2s`, false},
		{`The upstream capacity for the current model is saturated`, false},
		{``, false},
	}
	for _, tc := range cases {
		if got := isCapacitySaturationError(tc.text); got != tc.want {
			t.Errorf("isCapacitySaturationError(%q) = %v, want %v", tc.text, got, tc.want)
		}
	}
}
