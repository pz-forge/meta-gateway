package httpapi

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestForwardedChainKeepsTheHopsAfterJunk covers the shape nginx produces with
// proxy_add_x_forwarded_for: the caller's own X-Forwarded-For is kept as a prefix
// and the proxy appends the address it saw. One malformed element in that prefix
// used to discard the entire value, so the client's identity collapsed into the
// proxy — all such clients then shared the proxy's rate-limit bucket and audit
// identity instead of their own.
func TestForwardedChainKeepsTheHopsAfterJunk(t *testing.T) {
	chain := forwardedChain("not-an-ip, 203.0.113.7")
	if len(chain) != 1 || chain[0].String() != "203.0.113.7" {
		t.Fatalf("forwardedChain = %v, want the appended hop 203.0.113.7", chain)
	}

	chain = forwardedChain("1.2.3.4, garbage, 203.0.113.7")
	if len(chain) != 1 || chain[0].String() != "203.0.113.7" {
		t.Fatalf("forwardedChain = %v, want only the hop right of the junk", chain)
	}

	// A malformed entry on the right still fails closed: nothing usable remains,
	// so a caller cannot push its way past the trusted hop.
	if chain := forwardedChain("203.0.113.7, garbage"); len(chain) != 0 {
		t.Fatalf("forwardedChain = %v, want nothing when the newest hop is malformed", chain)
	}
	if chain := forwardedChain(""); len(chain) != 0 {
		t.Fatalf("forwardedChain(empty) = %v, want nothing", chain)
	}

	// A clean chain is unchanged.
	chain = forwardedChain("203.0.113.7, 10.0.0.1")
	if len(chain) != 2 || chain[0].String() != "203.0.113.7" || chain[1].String() != "10.0.0.1" {
		t.Fatalf("forwardedChain = %v, want both hops in order", chain)
	}
}

// TestClientIPSurvivesJunkPrefixInForwardedChain pins the resolver end: a
// trusted proxy appending the real client must still produce that client even
// when the caller prepended junk.
func TestClientIPSurvivesJunkPrefixInForwardedChain(t *testing.T) {
	resolver, _ := newClientIPResolver([]string{"10.0.0.0/8"}, nil)
	request := httptest.NewRequest(http.MethodGet, "/", nil)
	request.RemoteAddr = "10.0.0.2:1234"
	request.Header.Set("X-Forwarded-For", "not-an-ip, 203.0.113.7")
	resolver.Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if got := ClientIP(r).String(); got != "203.0.113.7" {
			t.Fatalf("client IP = %s, want 203.0.113.7", got)
		}
	})).ServeHTTP(httptest.NewRecorder(), request)
}
