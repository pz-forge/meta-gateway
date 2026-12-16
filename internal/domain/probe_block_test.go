package domain

import "testing"

func TestLooksLikeHTTPBlockPage(t *testing.T) {
	cases := []struct {
		name string
		body string
		want bool
	}{
		{
			name: "nginx 403 forbidden html",
			body: `<html><head><title>403 Forbidden</title></head><body><center><h1>403 Forbidden</h1></center><hr><center>nginx</center></body></html>`,
			want: true,
		},
		{
			name: "cloudflare challenge",
			body: `<!DOCTYPE html><html><head><title>Just a moment...</title></head><body>Checking your browser before accessing the site. Cloudflare</body></html>`,
			want: true,
		},
		{
			name: "captcha page",
			body: `<html><body>Please complete the captcha to continue.</body></html>`,
			want: true,
		},
		{
			name: "401 unauthorized text",
			body: `401 Unauthorized: access denied`,
			want: true,
		},
		{
			name: "attention required page",
			body: `<html><body>Attention Required! Cloudflare</body></html>`,
			want: true,
		},
		{
			name: "json model list is not a block page",
			body: `{"object":"list","data":[{"id":"gpt-4o","object":"model"}]}`,
			want: false,
		},
		{
			name: "json error object is not a block page",
			body: `{"error":{"message":"model not found","type":"invalid_request_error"}}`,
			want: false,
		},
		{
			name: "empty body is not a block page",
			body: ``,
			want: false,
		},
		{
			name: "plain text that is not a block page",
			body: `some unexpected but harmless text`,
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := LooksLikeHTTPBlockPage(tc.body); got != tc.want {
				t.Fatalf("LooksLikeHTTPBlockPage(%q) = %v, want %v", tc.body, got, tc.want)
			}
		})
	}
}
