package proxy

import (
	"encoding/json"
	"testing"
	"time"
)

func TestMaxOutputTokensFromError(t *testing.T) {
	cases := []struct {
		text string
		want int
	}{
		{"invalid_max_tokens: max_tokens must be at most 65536 for this model", 65536},
		{"max_tokens: 99999 > 8192, which is the maximum allowed number of output tokens", 8192},
		{"The maximum number of output tokens for this model is 4096", 4096},
		{"最大输出为 16384 tokens", 16384},
		{"invalid request: temperature out of range", 0},
		{"max_tokens must be at most 5", 0},
		{`{"error":"max_tokens (1048576) exceeds model's maximum output tokens (393216) for model deepseek-v4.1-flash:1017 (ref: 6f0a)"}`, 393216},
		{"max_output_tokens (65536) is the ceiling for this model", 65536},
		{"maximum number of output tokens (4096)", 4096},
		{"max output tokens（8192）", 8192},
		{"max_tokens (1048576) exceeds the model limit", 0},
	}
	for _, tc := range cases {
		if got := maxOutputTokensFromError(tc.text); got != tc.want {
			t.Errorf("maxOutputTokensFromError(%q)=%d, want %d", tc.text, got, tc.want)
		}
	}
}

func TestApplyMaxOutputTokenLimit(t *testing.T) {
	body := []byte(`{"model":"m","messages":[],"max_tokens":99999,"max_completion_tokens":70000}`)
	out, changed := applyMaxOutputTokenLimit(body, 65536)
	if !changed {
		t.Fatal("expected clamp to change body")
	}
	var obj map[string]any
	if err := json.Unmarshal(out, &obj); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	if obj["max_tokens"].(float64) != 65536 || obj["max_completion_tokens"].(float64) != 65536 {
		t.Fatalf("fields not clamped: %v", obj)
	}
	if _, again := applyMaxOutputTokenLimit(out, 65536); again {
		t.Fatal("second clamp should be a no-op")
	}
}

func TestAdaptRequestParamsDropsRejectedParam(t *testing.T) {
	body := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"temperature":0.7}`)
	out, actions := adaptRequestParams(body, `{"error":{"message":"Unsupported parameter: 'temperature' is not supported with this model."}}`)
	if len(actions) != 1 || actions[0] != "drop:temperature" {
		t.Fatalf("actions=%v, want drop:temperature", actions)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(out, &obj); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	if _, ok := obj["temperature"]; ok {
		t.Fatal("temperature should be dropped")
	}
	if _, ok := obj["messages"]; !ok {
		t.Fatal("messages must never be dropped")
	}
}

// Two attempts can touch the same parameter (dropped for one channel, clamped
// for the next). The echo header must name each parameter once, without blanks,
// or callers see duplicated noise and a stray trailing comma.
func TestJoinEchoListDedupesAndTrims(t *testing.T) {
	if got := joinEchoList([]string{"drop:temperature", " drop:temperature ", "", "clamp:max_tokens"}); got != "drop:temperature,clamp:max_tokens" {
		t.Fatalf("joinEchoList = %q", got)
	}
	if got := joinEchoList(nil); got != "" {
		t.Fatalf("joinEchoList(nil) = %q, want empty", got)
	}
}

func TestAdaptRequestParamsClampsAndRenames(t *testing.T) {
	body := []byte(`{"model":"m","messages":[],"max_tokens":99999}`)
	out, actions := adaptRequestParams(body, "max_tokens must be at most 8192")
	if len(actions) != 1 || actions[0] != "clamp:max_tokens=8192" {
		t.Fatalf("actions=%v", actions)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(out, &obj); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	var clamped int
	if err := json.Unmarshal(obj["max_tokens"], &clamped); err != nil || clamped != 8192 {
		t.Fatalf("max_tokens=%s (%v), want 8192", obj["max_tokens"], err)
	}

	body = []byte(`{"model":"m","messages":[],"max_tokens":1000}`)
	out, actions = adaptRequestParams(body, "Unsupported parameter: 'max_tokens' is not supported with this model. Use 'max_completion_tokens' instead.")
	if len(actions) == 0 {
		t.Fatal("expected rename action")
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(out, &raw); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	if _, ok := raw["max_completion_tokens"]; !ok {
		t.Fatalf("max_completion_tokens missing after rename: %s", out)
	}
}

func TestAdaptRequestParamsClampsParenthesizedOutputLimit(t *testing.T) {
	body := []byte(`{"model":"m","messages":[],"max_tokens":1048576}`)
	text := `{"error":"max_tokens (1048576) exceeds model's maximum output tokens (393216) for model deepseek-v4.1-flash:1017 (ref: 6f0a)"}`
	out, actions := adaptRequestParams(body, text)
	if len(actions) != 1 || actions[0] != "clamp:max_tokens=393216" {
		t.Fatalf("actions=%v, want clamp:max_tokens=393216", actions)
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(out, &obj); err != nil {
		t.Fatalf("invalid json: %v", err)
	}
	var clamped int
	if err := json.Unmarshal(obj["max_tokens"], &clamped); err != nil || clamped != 393216 {
		t.Fatalf("max_tokens=%s (%v), want 393216", obj["max_tokens"], err)
	}
}

func TestModelScopedFailureDetectionAndCooldown(t *testing.T) {
	if !isModelScopedUnavailable(503, `{"error":{"message":"当前分组 default 下对于模型 kimi-k2.7 无可用渠道"}}`) {
		t.Fatal("expected Chinese no-channel message to be model-scoped")
	}
	// Traditional-Chinese relay (zh-TW new-api, production channel 24): a
	// model-scoped gap must be recognized so only the (member, model) pair is
	// parked rather than the whole channel.
	for _, msg := range []string{
		`{"error":{"message":"這個模型的上游暫時無法使用（已試過其他渠道），請稍後再試或換一個模型"}}`,
		`{"error":{"message":"當前分組 default 下對於模型 kimi-k2.7 無可用渠道"}}`,
		`{"error":{"message":"分組 Rice 的模型 deepseek-v4.1-flash 暫無可用的渠道"}}`,
	} {
		if !isModelScopedUnavailable(502, msg) {
			t.Fatalf("expected Traditional-Chinese model-scoped message to be recognized: %s", msg)
		}
	}
	if isModelScopedUnavailable(401, `{"error":"no available channel"}`) {
		t.Fatal("401 must never be model-scoped")
	}
	if isModelScopedUnavailable(503, `{"error":"upstream overloaded"}`) {
		t.Fatal("generic 503 must not be model-scoped")
	}
	// A channel-wide overload must stay channel-wide even in Traditional
	// Chinese ("伺服器忙碌中（CPU 98%）") — it names no single model.
	if isModelScopedUnavailable(503, `{"error":{"message":"system_cpu_overloaded 伺服器忙碌中（CPU 98%），請稍後再試"}}`) {
		t.Fatal("generic Traditional-Chinese overload must not be model-scoped")
	}

	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	s := &Service{now: func() time.Time { return now }}
	s.recordModelCooldown(7, "Kimi-K2.7", time.Minute)
	if !s.isModelCooling(7, "kimi-k2.7") {
		t.Fatal("member/model should be cooling")
	}
	if s.isModelCooling(7, "other-model") {
		t.Fatal("sibling model must not be cooled")
	}
	if s.isModelCooling(8, "kimi-k2.7") {
		t.Fatal("sibling member must not be cooled")
	}
	now = now.Add(2 * time.Minute)
	if s.isModelCooling(7, "kimi-k2.7") {
		t.Fatal("cooldown should have expired")
	}
}

func TestLearnMaxOutputTokensCachesLimit(t *testing.T) {
	s := &Service{now: time.Now}
	if got := s.maxOutputTokensFor("m"); got != 0 {
		t.Fatalf("initial limit=%d, want 0", got)
	}
	s.learnMaxOutputTokens("m", "m", 65536)
	if got := s.maxOutputTokensFor("M"); got != 65536 {
		t.Fatalf("learned limit=%d, want 65536", got)
	}
}
