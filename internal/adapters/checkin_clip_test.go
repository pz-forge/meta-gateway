package adapters

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestRedactCheckinDetailClipsChineseOnRuneBoundary(t *testing.T) {
	msg := "签到失败: " + strings.Repeat("今日已签到过了", 30)
	got := redactCheckinDetail(msg)
	if !utf8.ValidString(got) {
		t.Fatalf("check-in detail is not valid UTF-8: %q", got)
	}
	if strings.ContainsRune(got, utf8.RuneError) {
		t.Fatalf("check-in detail contains U+FFFD: %q", got)
	}
	if !strings.HasSuffix(got, "…") {
		t.Fatalf("expected ellipsis suffix, got %q", got)
	}
	if len(got) > 240+len("…") {
		t.Fatalf("check-in detail len = %d", len(got))
	}
}

func TestRedactCheckinDetailKeepsShortMessage(t *testing.T) {
	if got := redactCheckinDetail("签到成功 +5"); got != "签到成功 +5" {
		t.Fatalf("got %q", got)
	}
}
