package httpapi

import (
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"testing"
)

func proxyRequest(in, out *http.Request) *httputil.ProxyRequest {
	return &httputil.ProxyRequest{In: in, Out: out}
}

func TestPluginRewriteProtectsInjectedAuthFromConnectionHeader(t *testing.T) {
	var key, authorization, query, path string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, authorization, query, path = r.Header.Get("X-Plugin-Key"), r.Header.Get("Authorization"), r.URL.RawQuery, r.URL.Path
		w.WriteHeader(200)
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL + "/actual")
	request := httptest.NewRequest(http.MethodGet, "http://gateway/old?t=admin-secret&keep=1", nil)
	request.Header.Set("Authorization", "Bearer admin-secret")
	request.Header.Set("Connection", "X-Plugin-Key")
	w := httptest.NewRecorder()
	newPluginReverseProxy(target, nil, sidecarAuthAdmin, "", "plugin-secret", "").ServeHTTP(w, request)
	if w.Code != 200 || key != "plugin-secret" || authorization != "" || query != "keep=1" || path != "/actual" {
		t.Fatalf("unsafe forwarding: status=%d key=%q auth=%q query=%q path=%q", w.Code, key, authorization, query, path)
	}
}

// TestPluginReverseProxyDropsConsoleCookies is the end-to-end companion: the
// browser's console session cookie must not reach the plugin process, while a
// cookie the plugin owns still does.
func TestPluginReverseProxyDropsConsoleCookies(t *testing.T) {
	var cookie string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookie = r.Header.Get("Cookie")
		w.WriteHeader(200)
	}))
	defer upstream.Close()
	target, _ := url.Parse(upstream.URL + "/actual")

	for _, mode := range []sidecarAuthMode{sidecarAuthAdmin, sidecarAuthPlugin} {
		request := httptest.NewRequest(http.MethodGet, "http://gateway/old?t=secret", nil)
		request.Header.Set("Cookie", "mg_team_session=live-session; mg_team_csrf=live-csrf; theme=dark")
		w := httptest.NewRecorder()
		newPluginReverseProxy(target, nil, mode, "plugin-token", "plugin-secret", "").ServeHTTP(w, request)
		if w.Code != 200 {
			t.Fatalf("mode %d: status = %d, want 200", mode, w.Code)
		}
		if cookie != "theme=dark" {
			t.Fatalf("mode %d: upstream Cookie = %q, want only the plugin's own cookie", mode, cookie)
		}
	}
}

// TestDropConsoleCookies pins the header filter used at the plugin boundary.
func TestDropConsoleCookies(t *testing.T) {
	cases := []struct {
		name   string
		in     []string
		wanted []string
	}{
		{"session only", []string{"mg_team_session=abc"}, nil},
		{"session and csrf", []string{"mg_team_session=abc; mg_team_csrf=def"}, nil},
		{"keeps plugin cookie", []string{"mg_team_session=abc; theme=dark"}, []string{"theme=dark"}},
		// Cookie names are case-sensitive: only the exact console cookies are
		// dropped, so a differently-cased cookie belongs to the plugin.
		{"different case is a different cookie", []string{"MG_TEAM_SESSION=abc; theme=dark"}, []string{"MG_TEAM_SESSION=abc; theme=dark"}},
		{"two headers merged per header", []string{"mg_team_session=abc; a=1", "b=2"}, []string{"a=1", "b=2"}},
		{"valueless cookie kept", []string{"voted; mg_team_session=abc"}, []string{"voted"}},
	}
	for _, testCase := range cases {
		got := dropConsoleCookies(testCase.in)
		if len(got) != len(testCase.wanted) {
			t.Fatalf("%s: got %q, want %q", testCase.name, got, testCase.wanted)
		}
		for i := range got {
			if got[i] != testCase.wanted[i] {
				t.Fatalf("%s: got %q, want %q", testCase.name, got, testCase.wanted)
			}
		}
	}
}

// TestPluginReverseProxyDropsConsoleCookie pins the leak that motivated the
// filter. AdminAuth accepts mg_team_session as an administrator, and the plugin
// entry points live outside adminGroup, so a browser opening a plugin page
// attached that cookie and ReverseProxy would forward it to the plugin process —
// a live admin credential in third-party hands.
func TestPluginReverseProxyDropsConsoleCookie(t *testing.T) {
	target := &url.URL{Scheme: "http", Host: "127.0.0.1:8081", Path: "/api"}

	build := func() (*http.Request, *http.Request) {
		in := httptest.NewRequest(http.MethodGet, "/admin/plugins/p1/proxy/?t=secret", nil)
		in.RemoteAddr = "10.0.0.9:1234"
		in.Header.Set("Cookie", "mg_team_session=live-session; mg_team_csrf=live-csrf; theme=dark")
		in.Header.Set("Authorization", "Bearer admin-token")

		out := in.Clone(in.Context())
		out.Header = in.Header.Clone()
		out.URL = &url.URL{Path: in.URL.Path}
		return in, out
	}

	adminMode := newPluginReverseProxy(target, nil, sidecarAuthAdmin, "plugin-token", "plugin-key", "")
	in, out := build()
	adminMode.Rewrite(proxyRequest(in, out))

	cookies := out.Header.Values("Cookie")
	if len(cookies) != 1 || cookies[0] != "theme=dark" {
		t.Fatalf("upstream Cookie = %q, want only the plugin's own cookie", cookies)
	}
	if got := out.Header.Get("Authorization"); got != "" {
		t.Fatalf("upstream Authorization = %q, want it removed in admin mode", got)
	}
	if got := out.Header.Get("X-Plugin-Key"); got != "plugin-key" {
		t.Fatalf("upstream X-Plugin-Key = %q, want plugin-key", got)
	}
	if got := out.URL.RawQuery; got != "" {
		t.Fatalf("upstream query = %q, want the token stripped", got)
	}

	pluginMode := newPluginReverseProxy(target, nil, sidecarAuthPlugin, "plugin-token", "plugin-key", "")
	in, out = build()
	pluginMode.Rewrite(proxyRequest(in, out))

	if cookies := out.Header.Values("Cookie"); len(cookies) != 1 || cookies[0] != "theme=dark" {
		t.Fatalf("plugin mode Cookie = %q, want only the plugin's own cookie", cookies)
	}
	if got := out.Header.Get("Authorization"); got != "Bearer plugin-token" {
		t.Fatalf("plugin mode Authorization = %q, want the plugin credential", got)
	}
}
