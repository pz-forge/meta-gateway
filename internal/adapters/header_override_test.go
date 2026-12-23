package adapters

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestListModelsApplyHeaderOverride(t *testing.T) {
	cases := []struct {
		name     string
		adapter  ModelAdapter
		body     string
		platform string
	}{
		{"openai", NewOpenAIModelAdapter("openai", http.DefaultClient), `{"data":[{"id":"gpt-4o"}]}`, "openai"},
		{"anthropic", NewAnthropicModelAdapter("anthropic", http.DefaultClient), `{"data":[{"id":"claude-3-5-sonnet"}]}`, "anthropic"},
		{"gemini", NewGeminiModelAdapter("gemini", http.DefaultClient), `{"models":[{"name":"models/gemini-1.5-pro"}]}`, "gemini"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotHeader, gotUA, gotHost string
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotHeader = r.Header.Get("X-Channel-Header")
				gotUA = r.Header.Get("User-Agent")
				gotHost = r.Host
				_, _ = io.WriteString(w, tc.body)
			}))
			defer upstream.Close()
			ctx := WithHeaderOverride(t.Context(), `{"X-Channel-Header":"mg-test","User-Agent":"MetaGateway/Test","Host":"evil.example"}`)
			if _, err := tc.adapter.ListModels(ctx, upstream.URL, "secret"); err != nil {
				t.Fatal(err)
			}
			if gotHeader != "mg-test" || gotUA != "MetaGateway/Test" {
				t.Fatalf("override headers not applied: X-Channel-Header=%q User-Agent=%q", gotHeader, gotUA)
			}
			if gotHost == "evil.example" {
				t.Fatalf("Host override must be ignored, got %q", gotHost)
			}
		})
	}
}
