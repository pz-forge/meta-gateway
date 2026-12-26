package httpapi

import (
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/lan/meta-gateway/internal/plugins"
)

// dropConsoleCookies removes this gateway's own session cookies from a Cookie
// header while keeping any cookie a plugin owns. The console stores the admin
// session in mg_team_session and AdminAuth accepts it, so it must never travel
// past this boundary.
func dropConsoleCookies(values []string) []string {
	kept := make([]string, 0, len(values))
	for _, header := range values {
		pairs := make([]string, 0, 4)
		for _, pair := range strings.Split(header, ";") {
			name, _, _ := strings.Cut(pair, "=")
			switch strings.TrimSpace(name) {
			case teamCookie, teamCSRFCookie:
				continue
			}
			if trimmed := strings.TrimSpace(pair); trimmed != "" {
				pairs = append(pairs, trimmed)
			}
		}
		if len(pairs) != 0 {
			kept = append(kept, strings.Join(pairs, "; "))
		}
	}
	return kept
}

// Both public plugin entry points share the credential and header boundary.
// Rewrite runs after hop-by-hop stripping, so client-controlled Connection
// headers cannot erase the plugin credential we inject.
func newPluginReverseProxy(target *url.URL, transport http.RoundTripper, mode sidecarAuthMode, token, key, config string) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(request *httputil.ProxyRequest) {
			req := request.Out
			req.URL.Scheme, req.URL.Host, req.URL.Path = target.Scheme, target.Host, target.Path
			req.URL.RawPath = ""
			if key != "" {
				req.Header.Set("X-Plugin-Key", key)
			}
			if config != "" {
				req.Header.Set(plugins.XPluginConfigHeader, config)
			}
			if mode == sidecarAuthAdmin {
				req.Header.Del("Authorization")
			} else if mode == sidecarAuthPlugin {
				req.Header.Set("Authorization", "Bearer "+token)
			}
			// A browser attaches this gateway's session cookie to every same-origin
			// request, and AdminAuth accepts that cookie for /admin. Forwarding it
			// would hand a third-party plugin a live administrator credential it
			// can replay, so the console pair is dropped here; any cookie the
			// plugin owns is passed through.
			if values := req.Header.Values("Cookie"); len(values) != 0 {
				req.Header.Del("Cookie")
				for _, value := range dropConsoleCookies(values) {
					req.Header.Add("Cookie", value)
				}
			}
			query := req.URL.Query()
			query.Del("t")
			req.URL.RawQuery = query.Encode()
			request.SetXForwarded()
		},
		ModifyResponse: func(resp *http.Response) error { setPluginSecurityHeaderValues(resp.Header); return nil },
	}
}
