package proxy

import (
	"errors"
	"io"
	"net/url"
	"strings"
	"testing"

	"github.com/lan/meta-gateway/internal/relay"
)

// The request log is readable by members, so an upstream failure must not carry
// a channel credential into proxy_logs.error_detail (or, in short form, into
// error_brief). Two shapes leak: Go's http client quotes the whole request URL —
// which may hold a query-string key — and relays echo the offending key back
// inside the error body.
func TestAttemptErrorDetailMasksCredentials(t *testing.T) {
	inner := errors.New("dial tcp 10.0.0.7:443: i/o timeout")
	result := &relay.Result{
		Err: &url.Error{
			Op:  "Post",
			URL: "https://generativelanguage.googleapis.com/v1beta/models/gemini:generateContent?key=AIzaSyD-EXAMPLEKEY_0123456789abcdef&alt=sse",
			Err: inner,
		},
	}
	got := attemptErrorDetail(result)

	if strings.Contains(got, "AIzaSyD-EXAMPLEKEY") {
		t.Fatalf("credential survived into error detail: %q", got)
	}
	// The diagnostic value must survive: host, parameter name and the cause.
	for _, want := range []string{"generativelanguage.googleapis.com", "key=***", "i/o timeout"} {
		if !strings.Contains(got, want) {
			t.Fatalf("error detail lost %q: %q", want, got)
		}
	}
}

func TestAttemptErrorDetailMasksKeyEchoedByUpstream(t *testing.T) {
	body := `{"error":{"message":"无效的令牌：sk-abcdefghijklmnopqrstuvwxyz012345，请重新填写","type":"invalid_request_error"}}`
	result := &relay.Result{
		StatusCode: 401,
		Body:       io.NopCloser(strings.NewReader(body)),
	}
	got := attemptErrorDetail(result)
	if strings.Contains(got, "sk-abcdefghijklmnopqrstuvwxyz012345") {
		t.Fatalf("echoed key survived into error detail: %q", got)
	}
	if !strings.Contains(got, "无效的令牌") {
		t.Fatalf("error message was lost: %q", got)
	}
}

func TestRedactSecrets(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{"query key", "Post \"https://h/v1?key=abc123&alt=sse\": EOF", "Post \"https://h/v1?key=***&alt=sse\": EOF"},
		{"query api_key", "GET https://h/x?api_key=zzz failed", "GET https://h/x?api_key=*** failed"},
		{"query token", "https://h/x?access_token=AAAAAAAA failed", "https://h/x?access_token=*** failed"},
		{"bearer", "upstream said: Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abc", "upstream said: Authorization: Bearer ***"},
		{"basic", "Authorization: Basic dXNlcjpwYXNzd29yZA==", "Authorization: Basic ***"},
		{"url userinfo", "dial https://user:hunter2@h/v1: refused", "dial https://***:***@h/v1: refused"},
		{"anthropic key", "Incorrect API key: sk-ant-api03-ABCDEFGHIJKLMNOPQRSTUV", "Incorrect API key: sk-***"},
		{"google key", "API key not valid: AIzaSyD-EXAMPLEKEY_0123456789abcdef", "API key not valid: AIza***"},
		{"groq key", "invalid key gsk_0123456789abcdefghij", "invalid key ***"},
		// Benign text must survive: these are the numbers people read in a log.
		{"token counts", "max_tokens=4096 prompt_tokens=120 completion_tokens=30", "max_tokens=4096 prompt_tokens=120 completion_tokens=30"},
		{"token limit", "context length token limit exceeded", "context length token limit exceeded"},
		{"plain host", "Post \"https://api.example.com/v1/chat/completions\": boom", "Post \"https://api.example.com/v1/chat/completions\": boom"},
		{"empty", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := redactSecrets(c.in); got != c.want {
				t.Fatalf("redactSecrets(%q) = %q, want %q", c.in, got, c.want)
			}
		})
	}
}
