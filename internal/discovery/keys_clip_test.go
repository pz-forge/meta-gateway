package discovery

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestTrimmedMessageClipsChineseOnRuneBoundary(t *testing.T) {
	msg := "测试失败：" + strings.Repeat("该密钥没有权限访问此模型", 20)
	got := trimmedMessage(msg)
	if !strings.HasSuffix(got, "…") {
		t.Fatalf("expected ellipsis suffix, got %q", got)
	}
	body := strings.TrimSuffix(got, "…")
	if len(body) > keyTestMessage {
		t.Fatalf("body len = %d > %d", len(body), keyTestMessage)
	}
	if !utf8.ValidString(got) {
		t.Fatalf("trimmed message is not valid UTF-8: %q", got)
	}
	if strings.ContainsRune(got, utf8.RuneError) {
		t.Fatalf("trimmed message contains U+FFFD: %q", got)
	}
	if !strings.HasPrefix(msg, body) {
		t.Fatalf("trimmed message is not a prefix")
	}
}

func TestTrimmedMessageKeepsShortMessage(t *testing.T) {
	if got := trimmedMessage("  ok\n"); got != "ok" {
		t.Fatalf("got %q", got)
	}
}
