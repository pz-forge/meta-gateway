package textclip

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestBytesNeverSplitsRune(t *testing.T) {
	s := "错误: " + strings.Repeat("无可用渠道", 30)
	cut, clipped := Bytes(s, 200)
	if !clipped {
		t.Fatalf("expected clipping")
	}
	if len(cut) > 200 {
		t.Fatalf("len=%d > 200", len(cut))
	}
	if !utf8.ValidString(cut) {
		t.Fatalf("clipped text is not valid UTF-8: %q", cut)
	}
	if !strings.HasPrefix(s, cut) {
		t.Fatalf("clipped text is not a prefix")
	}
}

func TestBytesExactAndShort(t *testing.T) {
	if got, clipped := Bytes("abc", 3); clipped || got != "abc" {
		t.Fatalf("got=%q clipped=%v", got, clipped)
	}
	if got, clipped := Bytes("abc", 10); clipped || got != "abc" {
		t.Fatalf("got=%q clipped=%v", got, clipped)
	}
	if got, clipped := Bytes("中文字", 9); clipped || got != "中文字" {
		t.Fatalf("got=%q clipped=%v", got, clipped)
	}
	// A cut in the middle of the first rune yields an empty prefix.
	if got, clipped := Bytes("中", 2); !clipped || got != "" {
		t.Fatalf("got=%q clipped=%v", got, clipped)
	}
	if got, clipped := Bytes("abc", 0); !clipped || got != "" {
		t.Fatalf("got=%q clipped=%v", got, clipped)
	}
	if got, clipped := Bytes("abc", -5); !clipped || got != "" {
		t.Fatalf("got=%q clipped=%v", got, clipped)
	}
}

func TestBytesHandlesEmoji(t *testing.T) {
	s := "ab😀cd"
	cut, clipped := Bytes(s, 5) // 2 bytes 'ab' + 4-byte emoji does not fit
	if !clipped || cut != "ab" {
		t.Fatalf("got=%q clipped=%v", cut, clipped)
	}
	if cut, clipped := Bytes(s, 6); !clipped || cut != "ab😀" {
		t.Fatalf("got=%q clipped=%v", cut, clipped)
	}
}

func TestRunes(t *testing.T) {
	if got, clipped := Runes("中文字符", 3); !clipped || got != "中文字" {
		t.Fatalf("got=%q clipped=%v", got, clipped)
	}
	if got, clipped := Runes("abc", 3); clipped || got != "abc" {
		t.Fatalf("got=%q clipped=%v", got, clipped)
	}
	if got, clipped := Runes("abc", 0); !clipped || got != "" {
		t.Fatalf("got=%q clipped=%v", got, clipped)
	}
}
