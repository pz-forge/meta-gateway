package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
)

func requestWithClientIP(ip string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/admin/login", nil)
	addr := netip.MustParseAddr(ip)
	return req.WithContext(context.WithValue(req.Context(), clientIPKey{}, addr))
}

// IPv6 clients usually own a whole /64, so per-source rate limits must bucket
// on the /64 rather than the full address; otherwise rotating addresses inside
// that /64 defeats the limiter and spends the shared global ceiling.
func TestClientIPBucketGroupsIPv6By64(t *testing.T) {
	a := ClientIPBucket(requestWithClientIP("2001:db8:abcd:1::1"))
	b := ClientIPBucket(requestWithClientIP("2001:db8:abcd:1:ffff:ffff:ffff:ffff"))
	c := ClientIPBucket(requestWithClientIP("2001:db8:abcd:2::1"))
	if a != b {
		t.Fatalf("same /64 must share a bucket: %q != %q", a, b)
	}
	if a == c {
		t.Fatalf("different /64 must not share a bucket: %q == %q", a, c)
	}
	if a != "2001:db8:abcd:1::/64" {
		t.Fatalf("bucket = %q, want 2001:db8:abcd:1::/64", a)
	}
}

func TestClientIPBucketKeepsIPv4PerAddress(t *testing.T) {
	a := ClientIPBucket(requestWithClientIP("203.0.113.7"))
	b := ClientIPBucket(requestWithClientIP("203.0.113.8"))
	if a != "203.0.113.7" || b != "203.0.113.8" {
		t.Fatalf("buckets = %q, %q", a, b)
	}
}

func TestClientIPBucketUnmapsIPv4InIPv6(t *testing.T) {
	got := ClientIPBucket(requestWithClientIP("::ffff:203.0.113.7"))
	if got != "203.0.113.7" {
		t.Fatalf("bucket = %q, want 203.0.113.7", got)
	}
}
