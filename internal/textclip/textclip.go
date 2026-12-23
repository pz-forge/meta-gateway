// Package textclip clips free-form text (upstream errors, check-in details,
// job errors) to a byte or rune budget without ever splitting a multi-byte
// UTF-8 rune in half. Slicing a Go string by bytes is cheap but turns Chinese
// or emoji tails into invalid UTF-8, which surfaces as U+FFFD in JSON/UI.
package textclip

import "unicode/utf8"

// Bytes returns the longest prefix of s that is at most maxBytes bytes long
// and ends on a rune boundary. The second result reports whether s was clipped.
func Bytes(s string, maxBytes int) (string, bool) {
	if maxBytes < 0 {
		maxBytes = 0
	}
	if len(s) <= maxBytes {
		return s, false
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut], true
}

// Runes returns the longest prefix of s that is at most maxRunes runes long.
// The second result reports whether s was clipped.
func Runes(s string, maxRunes int) (string, bool) {
	if maxRunes < 0 {
		maxRunes = 0
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i], true
		}
		count++
	}
	return s, false
}
