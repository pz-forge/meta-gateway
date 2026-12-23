package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/lan/meta-gateway/internal/relay"
)

// Upstreams on the Chinese sites answer with Chinese error text. The try
// endpoint caps relay errors at 300 bytes; cutting on a byte boundary used to
// split a multi-byte rune and JSON encoded the tail as U+FFFD.
func TestTryChatErrorTruncatesOnRuneBoundary(t *testing.T) {
	// 8 ASCII bytes + 30 * 15 Chinese bytes = 458 bytes; the 300-byte cut lands
	// 292 bytes into the Chinese part (97 runes + 1 byte), i.e. inside a rune.
	message := "错误: " + strings.Repeat("无可用渠道", 30)
	handler := &TryHandler{}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/admin/try/chat", nil)

	handler.writeTryChatError(rec, req, &relay.Result{Err: errors.New("proxy: " + message)})

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
	var payload map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("response is not valid JSON: %v (%q)", err, rec.Body.String())
	}
	got := payload["error"]
	if !utf8.ValidString(got) {
		t.Fatalf("error text is not valid UTF-8: %q", got)
	}
	if strings.ContainsRune(got, utf8.RuneError) {
		t.Fatalf("error text contains U+FFFD from a mid-rune cut: %q", got)
	}
	if !strings.HasSuffix(got, "…") {
		t.Fatalf("long error text was not truncated: %q", got)
	}
	if len(got) > 300+len("…") {
		t.Fatalf("truncated text is %d bytes, want <= 300 + ellipsis", len(got))
	}
	if !strings.HasPrefix(got, "错误: 无可用渠道") {
		t.Fatalf("prefix lost: %q", got)
	}
}

// Short messages must come back untouched (no ellipsis, no truncation).
func TestTryChatErrorKeepsShortMessage(t *testing.T) {
	handler := &TryHandler{}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/admin/try/chat", nil)

	handler.writeTryChatError(rec, req, &relay.Result{Err: errors.New("proxy: 上游拒绝")})

	var payload map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("response is not valid JSON: %v", err)
	}
	if payload["error"] != "上游拒绝" {
		t.Fatalf("error = %q, want 上游拒绝", payload["error"])
	}
}
