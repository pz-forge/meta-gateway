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
