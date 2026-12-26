package httpapi

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"

	"github.com/lan/meta-gateway/internal/auth"
)

type clientIPKey struct{}

type clientIPResolver struct {
	trusted []netip.Prefix
	logger  *slog.Logger
	// warned keeps the ignored-forwarding notice to one line per process: it
	// describes a deployment fact, not a per-request event.
	warned sync.Once
}

func newClientIPResolver(values []string, logger *slog.Logger) (*clientIPResolver, error) {
	result := &clientIPResolver{logger: logger}
	for _, value := range values {
		prefix, err := netip.ParsePrefix(value)
		if err != nil {
			return nil, err
		}
		result.trusted = append(result.trusted, prefix.Masked())
	}
	return result, nil
}

func (c *clientIPResolver) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		peer := remoteIP(r.RemoteAddr)
		ip := peer
		if c.contains(peer) {
			chain := forwardedChain(r.Header.Get("X-Forwarded-For"))
			for i := len(chain) - 1; i >= 0; i-- {
				if !c.contains(chain[i]) {
					ip = chain[i]
					break
				}
			}
		}
		c.warnIgnoredForwarding(r, peer, ip)
		ctx := context.WithValue(r.Context(), clientIPKey{}, ip)
		ctx = auth.WithClientIP(ctx, ip.String())
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// warnIgnoredForwarding reports the deployment mistake that hides behind a proxy
// nobody trusts: forwarding headers arrive, they are ignored on purpose, and the
// client turns out to be the proxy — so every caller shares one rate-limit bucket
// and one audit identity. The header value is never logged (a caller controls it);
// the peer is what the operator has to add to TRUSTED_PROXY_CIDRS.
func (c *clientIPResolver) warnIgnoredForwarding(r *http.Request, peer, resolved netip.Addr) {
	if c.logger == nil || resolved != peer {
		return
	}
	header := ""
	for _, name := range []string{"X-Forwarded-For", "X-Real-IP", "Forwarded"} {
		if strings.TrimSpace(r.Header.Get(name)) != "" {
			header = name
			break
		}
	}
	if header == "" {
		return
	}
	c.warned.Do(func() {
		c.logger.Warn("forwarding header ignored: every client behind this proxy shares one identity",
			"peer", peer.String(), "header", header, "trusted_proxy_cidrs", len(c.trusted))
	})
}

func ClientIP(r *http.Request) netip.Addr {
	if value, ok := r.Context().Value(clientIPKey{}).(netip.Addr); ok {
		return value
	}
	return remoteIP(r.RemoteAddr)
}

// ClientIPBucket returns the key used for per-client rate limits. IPv6
// addresses are masked to their /64: a single host usually owns a whole /64
// (residential ISPs, VPS), so keying the login limiter on the full address
// lets an attacker rotate addresses inside its own /64 and burn through the
// shared global login ceiling instead of its per-source budget. IPv4 and
// IPv4-mapped addresses keep one bucket per address.
func ClientIPBucket(r *http.Request) string {
	addr := ClientIP(r).Unmap()
	if !addr.IsValid() {
		return ""
	}
	if addr.Is6() {
		if prefix, err := addr.Prefix(64); err == nil {
			return prefix.String()
		}
	}
	return addr.String()
}

func (c *clientIPResolver) contains(addr netip.Addr) bool {
	addr = addr.Unmap()
	for _, prefix := range c.trusted {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func remoteIP(value string) netip.Addr {
	host, _, err := net.SplitHostPort(strings.TrimSpace(value))
	if err != nil {
		host = strings.TrimSpace(value)
	}
	addr, _ := netip.ParseAddr(strings.Trim(host, "[]"))
	return addr.Unmap()
}

// forwardedChain parses the entries that the trusted hops appended. The rightmost
// entry is the most recent one, so parsing starts there and stops at the first
// entry that does not parse: a proxy that appends (nginx's
// proxy_add_x_forwarded_for) preserves a caller-supplied prefix, and one junk
// element there used to null the whole value — the caller then fell back to the
// proxy's own address, so every such caller shared one rate-limit bucket and one
// audit identity, and a single client sending a malformed header could exhaust
// the bucket every client shares. Stopping instead keeps the real client the
// trusted proxy appended. A malformed entry on the right still fails closed, so a
// caller cannot push its way past a trusted hop.
func forwardedChain(value string) []netip.Addr {
	parts := strings.Split(value, ",")
	usable := len(parts)
	for usable > 0 {
		if _, err := netip.ParseAddr(strings.TrimSpace(parts[usable-1])); err != nil {
			break
		}
		usable--
	}
	result := make([]netip.Addr, 0, len(parts)-usable)
	for _, part := range parts[usable:] {
		addr, _ := netip.ParseAddr(strings.TrimSpace(part))
		result = append(result, addr.Unmap())
	}
	return result
}
