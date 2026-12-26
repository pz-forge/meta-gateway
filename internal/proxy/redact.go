package proxy

import "regexp"

// Upstream failures end up in proxy_logs.error_detail and, in short form, in
// error_brief. Both are served to members through the request log, so the text
// must not carry credentials. Two common shapes leak them:
//
//   - Go's http client renders a *url.Error as `Post "https://host/v1?key=...":
//     dial tcp: ...`, so any channel configured with a query-string credential
//     (Gemini-style ?key=, or ?token=) writes its own key into a log row.
//   - Relays and upstreams echo the offending key back inside the error body
//     ("无效的令牌：sk-...", "Incorrect API key provided: AIza...").
//
// Neither is visible in the response the caller gets, but both persist for the
// retention window and are readable by every member who can open a request, so
// they are masked before the text is stored. Masking keeps the shape of the
// message: the host, the cause and the parameter name stay readable.
var secretPatterns = []struct {
	re   *regexp.Regexp
	repl string
}{
	// Credentials in a query string or as k=v inside an error body. The word
	// boundary keeps max_tokens=... and prompt_tokens=... intact (the value
	// there is preceded by "_", which is a word character).
	{regexp.MustCompile(`(?i)\b(api[_-]?key|apikey|key|access[_-]?token|refresh[_-]?token|auth[_-]?token|token|client[_-]?secret|secret|password|passwd|pwd|signature|sig)\s*=\s*([^&\s"'<>]+)`), "${1}=***"},
	// Authorization header echoed back as text.
	{regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=\-]{8,}`), "${1} ***"},
	// user:password@ in a URL.
	{regexp.MustCompile(`://[^/\s:@"'<>]+:[^/\s@"'<>]+@`), "://***:***@"},
	// Well-known provider key shapes appearing bare in a message.
	{regexp.MustCompile(`\bsk-(?:ant-)?[A-Za-z0-9_\-]{16,}`), "sk-***"},
	{regexp.MustCompile(`\bAIza[0-9A-Za-z_\-]{30,}`), "AIza***"},
	{regexp.MustCompile(`\b(?:hf_|gsk_|xai-|nvapi-)[A-Za-z0-9_\-]{16,}`), "***"},
}

// redactSecrets masks credential-looking fragments in text destined for a log
// row. It never returns a shorter-than-needed message: only the secret values
// are replaced.
func redactSecrets(text string) string {
	if text == "" {
		return text
	}
	for _, p := range secretPatterns {
		text = p.re.ReplaceAllString(text, p.repl)
	}
	return text
}

// RedactSecrets runs the same masking over error text that is assembled outside
// this package. proxy_logs.error_detail is served to members, so the delivery
// completion path has to mask anything it copies out of an upstream error
// before it stores it.
func RedactSecrets(text string) string {
	return redactSecrets(text)
}
