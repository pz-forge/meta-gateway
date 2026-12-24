package webhook

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
)

// roundTripFunc lets a test fail every request at the transport layer, the
// way a TCP reset does — http.Client wraps that in a *url.Error carrying the
// full request URL (which for Telegram/ServerChan contains the credential).
type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestDeliveryTransportErrorsNeverPersistSecrets(t *testing.T) {
	const (
		tgToken  = "8676579641:AAFESECRETBOTTOKEN"
		barkURL  = "https://bark.example.com/BARKKEYSECRET"
		scKey    = "SCTSECRETKEY123"
		hookURL  = "https://hooks.example.com/alert?access_token=HOOKSECRET456"
		chatID   = "7835423501"
		resetMsg = "read tcp 10.0.0.1:443: connection reset by peer"
	)
	var buf bytes.Buffer
	prevOut := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(prevOut)

	var hits atomic.Int32
	n := New("", 0)
	n.client = &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		hits.Add(1)
		return nil, errors.New(resetMsg)
	})}
	n.SetAlertConfig(AlertConfig{
		TelegramBotToken: tgToken,
		TelegramChatID:   chatID,
		BarkURL:          barkURL,
		ServerChanKey:    scKey,
		WebhookURL:       hookURL,
	})

	res := n.SendAlertResult(context.Background(), AlertError, "channel down", "body")
	if res.Delivered {
		t.Fatal("delivered = true, want false when every transport fails")
	}
	secrets := []string{tgToken, "AAFESECRETBOTTOKEN", "8676579641", scKey, "HOOKSECRET456", "BARKKEYSECRET"}
	checked := []string{res.Reason, buf.String()}
	for _, text := range checked {
		for _, secret := range secrets {
			if strings.Contains(text, secret) {
				t.Fatalf("secret %q leaked into %q", secret, text)
			}
		}
	}
	// The reason (clipped to its rune budget) and the log must still be
	// actionable: channel name, host and cause remain.
	for _, want := range []string{"telegram", "api.telegram.org", resetMsg, "serverchan", "sctapi.ftqq.com", "bark", "bark.example.com", "webhook", "hooks.example.com"} {
		if !strings.Contains(res.Reason, want) && !strings.Contains(buf.String(), want) {
			t.Fatalf("diagnostic detail %q missing from reason=%q logs=%q", want, res.Reason, buf.String())
		}
	}
	// No path/query from any configured URL may survive.
	for _, leak := range []string{"/bot", "sendMessage", ".send", "access_token", "/notify"} {
		if strings.Contains(res.Reason, leak) || strings.Contains(buf.String(), leak) {
			t.Fatalf("URL path/query fragment %q leaked", leak)
		}
	}
	if got := hits.Load(); got != 8 {
		t.Fatalf("transport hits = %d, want 8 (4 channels x initial + retry)", got)
	}
}

func TestMaskDeliverySecretsCoversEveryConfiguredSecret(t *testing.T) {
	cfg := AlertConfig{
		WebhookURL:       "https://hook.example.com/a?key=HOOK",
		BarkURL:          "https://bark.example.com/BARKKEY",
		ServerChanKey:    "SCTKEY",
		TelegramBotToken: "123:TGTOKEN",
		SMTPPassword:     "SMTPPASS",
	}
	in := fmt.Sprintf("%s %s %s %s %s ok", cfg.WebhookURL, cfg.BarkURL, cfg.ServerChanKey, cfg.TelegramBotToken, cfg.SMTPPassword)
	got := maskDeliverySecrets(in, cfg, "https://legacy.example.com/LEGACYKEY")
	for _, secret := range []string{"HOOK", "BARKKEY", "SCTKEY", "TGTOKEN", "SMTPPASS", "LEGACYKEY"} {
		if strings.Contains(got, secret) {
			t.Fatalf("maskDeliverySecrets left %q in %q", secret, got)
		}
	}
	if !strings.HasSuffix(got, " ok") {
		t.Fatalf("maskDeliverySecrets dropped non-secret context: %q", got)
	}
}

func TestRedactURLTransportError(t *testing.T) {
	cause := errors.New("dial tcp: i/o timeout")
	raw := &url.Error{Op: "Post", URL: "https://api.telegram.org/bot123:SECRET/sendMessage?q=1", Err: cause}
	got := redactURLTransportError(raw)
	var uerr *url.Error
	if !errors.As(got, &uerr) {
		t.Fatalf("redacted error is not *url.Error: %T", got)
	}
	if uerr.URL != "https://api.telegram.org" {
		t.Fatalf("redacted URL = %q, want host only", uerr.URL)
	}
	if !errors.Is(got, cause) || !strings.Contains(got.Error(), "i/o timeout") {
		t.Fatalf("redacted error lost cause: %v", got)
	}
	if strings.Contains(got.Error(), "SECRET") || strings.Contains(got.Error(), "sendMessage") {
		t.Fatalf("redacted error still carries secret: %v", got)
	}

	plain := errors.New("plain failure")
	if redacted := redactURLTransportError(plain); redacted != plain {
		t.Fatalf("non-url error = %v, want unchanged", redacted)
	}
	if redactURLTransportError(nil) != nil {
		t.Fatal("nil error should stay nil")
	}
	invalid := &url.Error{Op: "Post", URL: "::not-a-url::", Err: cause}
	if got := redactURLTransportError(invalid).Error(); strings.Contains(got, "not-a-url") {
		t.Fatalf("unparseable URL leaked: %v", got)
	}
}
