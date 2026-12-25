package httpapi

import (
	"net/http"
	"testing"

	"github.com/lan/meta-gateway/internal/proxy"
)

// The relay may drop or clamp client parameters after an upstream 400/422. The
// caller has to be able to tell that its body was not forwarded verbatim, so the
// echo header must survive the response header allowlist.
func TestCopyResponseHeadersForwardsAdaptedParams(t *testing.T) {
	src := http.Header{}
	src.Set(proxy.AdaptedParamsEchoHeader, "response_format,tool_choice")

	dst := http.Header{}
	copyResponseHeaders(dst, src, false)

	if got := dst.Get(proxy.AdaptedParamsEchoHeader); got != "response_format,tool_choice" {
		t.Fatalf("adapted-params echo = %q, want the original list", got)
	}
}

// Without an adaptation the header must not appear at all: an empty echo would
// read as "something was changed" to callers that check for its presence.
func TestCopyResponseHeadersOmitsAbsentAdaptedParams(t *testing.T) {
	dst := http.Header{}
	copyResponseHeaders(dst, http.Header{}, false)

	if _, ok := dst[proxy.AdaptedParamsEchoHeader]; ok {
		t.Fatalf("adapted-params echo set with nothing adapted: %+v", dst)
	}
}
