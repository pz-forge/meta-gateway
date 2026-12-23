package httpapi

import (
	"net/http"
	"testing"
)

func TestCopyResponseHeadersRetryAfterBounded(t *testing.T) {
	cases := map[string]string{
		"120":                           "120",
		" 30 ":                          "30",
		"0":                             "0",
		"999999":                        "86400",
		"-5":                            "",
		"soon":                          "",
		"1\r\nX-Injected: yes":          "",
		"Wed, 21 Oct 2015 07:28:00 GMT": "Wed, 21 Oct 2015 07:28:00 GMT",
	}
	for in, want := range cases {
		src := http.Header{}
		if in != "" {
			src.Set("Retry-After", in)
		}
		dst := http.Header{}
		copyResponseHeaders(dst, src, false)
		if got := dst.Get("Retry-After"); got != want {
			t.Fatalf("Retry-After %q -> %q, want %q", in, got, want)
		}
	}
}

func TestReplayResponseHeadersSanitizesRetryAfter(t *testing.T) {
	src := http.Header{}
	src.Set("Retry-After", "999999")
	src.Set("Content-Type", "application/json")
	src.Set("X-Request-Id", "abc")
	got := replayResponseHeaders(src)
	if got["Retry-After"] != "86400" || got["Content-Type"] != "application/json" || got["X-Request-Id"] != "abc" {
		t.Fatalf("headers = %+v", got)
	}
	src.Set("Retry-After", "soon")
	if _, ok := replayResponseHeaders(src)["Retry-After"]; ok {
		t.Fatalf("invalid Retry-After leaked: %+v", replayResponseHeaders(src))
	}
}
