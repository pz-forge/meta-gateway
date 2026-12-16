package domain

import "strings"

// IsProbeBlockedText reports whether an upstream error message says the
// request was rejected by the provider's anti-probe guard (short probe-like
// prompts such as "ping"/"hi"). The block is specific to the request payload
// rather than the channel's account or the model itself, so callers must not
// treat it as a channel cooldown or a model-health failure.
func IsProbeBlockedText(text string) bool {
	lower := strings.ToLower(strings.TrimSpace(text))
	if lower == "" {
		return false
	}
	for _, marker := range []string{
		"anti_probe_blocked", "anti-probe", "probe_blocked", "probe blocked",
		"反测活", "测活关键词", "测活拦截",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

// LooksLikeHTTPBlockPage reports whether a model-list response body is an HTTP
// block/challenge page rather than a JSON model list. Many CDNs answer 200 with
// an HTML body saying "403 Forbidden" / "401 Unauthorized" / a Cloudflare
// "Just a moment …" challenge / a captcha / an "Attention Required" page. The
// adapter's JSON parse then fails and would otherwise report a misleading
// invalid_payload ("check base URL / key"), sending the operator off to re-type
// the URL while the upstream is simply refusing the probe. Naming this lets the
// console show what is actually happening and lets the sweeper back off instead
// of re-probing a door that is actively refusing it.
func LooksLikeHTTPBlockPage(body string) bool {
	text := strings.ToLower(strings.TrimSpace(body))
	if text == "" {
		return false
	}
	// A JSON body is a real API answer (even an error object); only flag the
	// non-JSON bodies that parseModelList could not have understood anyway.
	if strings.HasPrefix(text, "{") || strings.HasPrefix(text, "[") {
		return false
	}
	for _, marker := range []string{
		"403 forbidden", "401 unauthorized", "access denied",
		"cloudflare", "captcha", "attention required", "challenge",
		"just a moment", "enable javascript",
	} {
		if strings.Contains(text, marker) {
			return true
		}
	}
	return false
}
