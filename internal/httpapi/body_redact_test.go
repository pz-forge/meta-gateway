package httpapi

import (
	"strings"
	"testing"
)

func TestRedactCapturedBody(t *testing.T) {
	cases := []struct {
		name   string
		in     string
		want   []string // substrings that must be present after redaction
		absent []string // substrings that must be gone
	}{
		{
			name:   "openai api key",
			in:     `{"model":"gpt-4","api_key":"sk-abcdef1234567890abcdef"}`,
			want:   []string{"[REDACTED]", `"api_key":"`},
			absent: []string{"sk-abcdef1234567890abcdef"},
		},
		{
			name:   "bearer header echoed into prompt",
			in:     `{"messages":[{"role":"user","content":"Authorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"}]}`,
			absent: []string{"eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9"},
		},
		{
			name:   "telegram bot token in chat text",
			in:     `{"messages":[{"role":"user","content":"use 8936592532:AAHX8-qdkhTYnVEmQT2bW6LolFJsSTGOJc0 to push"}]}`,
			absent: []string{"AAHX8-qdkhTYnVEmQT2bW6LolFJsSTGOJc0"},
			want:   []string{"[REDACTED]"},
		},
		{
			name:   "url query token",
			in:     `POST /v1/chat?access_token=abcdefghijklmnop HTTP/1.1`,
			absent: []string{"abcdefghijklmnop"},
			want:   []string{"access_token=[REDACTED]"},
		},
		{
			name:   "json token field",
			in:     `{"auth_token":"0123456789abcdef","model":"x"}`,
			absent: []string{"0123456789abcdef"},
			want:   []string{`"auth_token":"[REDACTED]"`},
		},
		{
			name:   "clean body untouched",
			in:     `{"model":"gpt-4","messages":[{"role":"user","content":"hello"}]}`,
			want:   []string{`{"model":"gpt-4","messages":[{"role":"user","content":"hello"}]}`},
			absent: []string{"[REDACTED]"},
		},
		{
			name:   "clean body with colon untouched",
			in:     `{"usage":{"prompt_tokens":10,"completion_tokens":5}}`,
			absent: []string{"[REDACTED]"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := redactCapturedBody(tc.in)
			for _, w := range tc.want {
				if !strings.Contains(got, w) {
					t.Fatalf("redacted output missing %q:\n in=%q\nout=%q", w, tc.in, got)
				}
			}
			for _, a := range tc.absent {
				if strings.Contains(got, a) {
					t.Fatalf("redacted output still contains secret %q:\n in=%q\nout=%q", a, tc.in, got)
				}
			}
		})
	}
}
