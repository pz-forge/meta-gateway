package httpapi

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"
)

// TestHeadAsGetRoutesThroughCatchAll guards the production-only regression
// that middleware.GetHead silently stopped working once the plugin fallback
// route r.Handle("/*", ...) was registered: the method-agnostic catch-all made
// chi.Routes.Match(HEAD, path) succeed for every path, so GetHead never
// rewrote HEAD to GET and HEAD /, /landing, /metrics returned 404.
func TestHeadAsGetRoutesThroughCatchAll(t *testing.T) {
	r := chi.NewRouter()
	r.Use(headAsGet)
	r.Get("/landing", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("landing")) })
	r.Get("/console/", func(w http.ResponseWriter, req *http.Request) {
		http.Redirect(w, req, "/console", http.StatusTemporaryRedirect)
	})
	// The plugin API fallback: matches every path and every method.
	r.Handle("/*", http.NotFoundHandler())
	admin := chi.NewRouter()
	admin.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Header.Get("X-Admin") != "ok" {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, req)
		})
	})
	admin.Get("/sites", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("sites")) })
	r.Mount("/admin", admin)

	server := httptest.NewServer(r)
	defer server.Close()
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	for _, tc := range []struct {
		path, token string
		status      int
		location    string
	}{
		{"/landing", "", http.StatusOK, ""},
		{"/console/", "", http.StatusTemporaryRedirect, "/console"},
		{"/admin/sites", "", http.StatusUnauthorized, ""},
		{"/admin/sites", "ok", http.StatusOK, ""},
		{"/missing", "", http.StatusNotFound, ""},
	} {
		req, err := http.NewRequest(http.MethodHead, server.URL+tc.path, nil)
		if err != nil {
			t.Fatal(err)
		}
		if tc.token != "" {
			req.Header.Set("X-Admin", tc.token)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != tc.status || len(body) != 0 || resp.Header.Get("Location") != tc.location {
			t.Fatalf("HEAD %s token=%q status=%d body=%q location=%q", tc.path, tc.token, resp.StatusCode, body, resp.Header.Get("Location"))
		}
	}
}
