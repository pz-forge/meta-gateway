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
	// Retry-path category from proxy/proxy_classify.go: a channel that cannot
	// serve non-stream requests. Written to proxy_logs.error_brief like the rest.
	"stream_only_channel",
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

// classifyErrorBriefText in proxy/error_brief.go is the last line of defence
// for a non-stream 4xx body the adapters could not categorise: whatever it
// returns is written verbatim to proxy_logs.error_brief. Two of its five
// categories (model_not_found, modality_rejected) had no catalog entry, so the
// Logs page rendered them as "unknown". Parse the table instead of listing the
// names here so a new needle category cannot drift out of the console again.
func TestConsoleClassifiesErrorBriefTextCategories(t *testing.T) {
	source, err := os.ReadFile(filepath.Join("..", "proxy", "error_brief.go"))
	if err != nil {
		t.Fatalf("read error_brief.go: %v", err)
	}
	body := string(source)
	start := strings.Index(body, "func classifyErrorBriefText(")
	if start < 0 {
		t.Fatal("classifyErrorBriefText not found in error_brief.go")
	}
	body = body[start:]
	if end := strings.Index(body, "\nfunc "); end > 0 {
		body = body[:end]
	}
	matches := regexp.MustCompile(`\{"([a-z_]+)",\s*\[\]string\{`).FindAllStringSubmatch(body, -1)
	if len(matches) < 4 {
		t.Fatalf("expected classifyErrorBriefText categories, found %d", len(matches))
	}

	raw, err := os.ReadFile(filepath.Join("..", "..", "web", "src", "errorCatalog.ts"))
	if err != nil {
		t.Fatalf("read errorCatalog.ts: %v", err)
	}
	catalog := string(raw)
	for _, m := range matches {
		category := m[1]
		re := regexp.MustCompile(`(?m)^\s*` + regexp.QuoteMeta(category) + `\s*:\s*"[a-z_]+",`)
		if !re.MatchString(catalog) {
			t.Errorf("classifyErrorBriefText can log %q as error_brief, but web/src/errorCatalog.ts has no class for it", category)
		}
	}
}
