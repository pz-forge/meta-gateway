package httpapi

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Briefs the backend writes to proxy_logs.error_brief for stream/retry paths.
// The console classifies them through web/src/errorCatalog.ts; a missing key
// shows up as "unknown" in the Logs page. duplicate_reasoning_content was
// emitted 3 times in production since 2026-12-21 without a catalog entry.
var consoleClassifiedBriefs = []string{
	"duplicate_reasoning_content",
	"duplicate_reasoning",
	"stream_error_frame",
	"stream_interrupted",
	"stream_delivery_error",
	"client_canceled",
	"refresh_retry",
}

func TestConsoleClassifiesLoggedStreamBriefs(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "web", "src", "errorCatalog.ts"))
	if err != nil {
		t.Fatalf("read errorCatalog.ts: %v", err)
	}
	text := string(raw)
	for _, brief := range consoleClassifiedBriefs {
		re := regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(brief) + `\s*:\s*"[a-z_]+",`)
		if !re.MatchString(text) {
			t.Errorf("error_brief %q is logged by the backend but missing from web/src/errorCatalog.ts", brief)
		}
	}
	// Dynamic rule briefs (error_rule_<action>) are handled by a prefix match.
	if !strings.Contains(text, `startsWith("error_rule_")`) {
		t.Error("classForRaw must map error_rule_* briefs to a class")
	}
	// Any retryable upstream status is logged as upstream_status_<code>; the
	// console must classify codes without a dedicated entry (production has
	// 524 x29, 530 x3, 522 x1) instead of falling back to "unknown".
	if !strings.Contains(text, "function classForStatus(") || !strings.Contains(text, "status >= 400 && status <= 599") {
		t.Error("errorCatalog.ts must classify unlisted upstream_status_<code> values by status range")
	}
}
