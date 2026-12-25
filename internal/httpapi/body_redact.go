package httpapi

import (
	"regexp"
	"strings"
)

// Captured request/response bodies are persisted to proxy_log_bodies for admin
// debugging and replay. They are the raw bytes the gateway forwarded, so any
// credential a client puts in the payload (an Authorization header folded into
// a provider envelope, a bot token pasted into a chat message, an `api_key`
// field in a tool call) would be stored verbatim and then copied into every
// SQLite backup. Mask obvious secrets before they reach the store so the debug
// value survives without retaining live credentials.

const redactedMarker = "[REDACTED]"

var (
	// Bearer tokens in raw headers or JSON strings: "Authorization: Bearer x".
	bearerPattern = regexp.MustCompile(`(?i)(bearer\s+)([A-Za-z0-9._~+/:=-]{8,})`)
	// OpenAI-style API keys.
	skKeyPattern = regexp.MustCompile(`sk-[A-Za-z0-9_-]{8,}`)
	// Common JSON credential fields: "api_key":"...", "token":"...", etc.
	jsonSecretPattern = regexp.MustCompile(`(?i)"(api[_-]?key|access[_-]?token|auth[_-]?token|refresh[_-]?token|secret|password|client[_-]?secret|bot[_-]?token)"\s*:\s*"([^"]{8,})"`)
	// Telegram bot tokens embedded anywhere (numeric id + secret half).
	telegramTokenPattern = regexp.MustCompile(`\b\d{6,}:[A-Za-z0-9_-]{30,}\b`)
	// URL query credentials: api_key=..., token=..., access_token=...
	urlSecretPattern = regexp.MustCompile(`(?i)([?&](?:api[_-]?key|access[_-]?token|auth[_-]?token|key|token)=)([^&\s"'\\]{8,})`)
)

// redactCapturedBody masks obvious secret material in a captured body while
// keeping the surrounding structure readable. It returns the input unchanged
// when nothing looks sensitive, so the common case stays cheap.
func redactCapturedBody(s string) string {
	if s == "" || !looksSensitive(s) {
		return s
	}
	s = bearerPattern.ReplaceAllString(s, "${1}"+redactedMarker)
	s = skKeyPattern.ReplaceAllString(s, redactedMarker)
	s = jsonSecretPattern.ReplaceAllString(s, `"${1}":"`+redactedMarker+`"`)
	s = urlSecretPattern.ReplaceAllString(s, "${1}"+redactedMarker)
	s = telegramTokenPattern.ReplaceAllString(s, redactedMarker)
	return s
}

// looksSensitive is a cheap pre-filter so five regexes are not run over every
// captured body (most are clean model responses).
func looksSensitive(s string) bool {
	lower := strings.ToLower(s)
	for _, needle := range []string{
		"bearer", "sk-", "api_key", "apikey", "api-key",
		"access_token", "auth_token", "refresh_token", "password",
		"secret", "bot_token", "credit",
		"=&key=", "?key=", "&token=", "?token=",
	} {
		if strings.Contains(lower, needle) {
			return true
		}
	}
	// Telegram-style tokens have no keyword, only "<digits>:<base64ish>".
	return telegramTokenPattern.MatchString(s)
}
