// Package webhook provides a throttled outbound notifier for operational
// events (channel auto-disabled / recovered / consecutive-failure thresholds)
// plus a multi-channel alert matrix (webhook / bark / serverchan / telegram /
// smtp) with content-signature cooldown. Notifications are best-effort and
// never block the request path.
package webhook

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/smtp"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Kind identifies the operational event being reported.
type Kind string

const (
	// ChannelDisabled fires when a channel is auto-disabled after reaching the
	// consecutive-failure threshold.
	ChannelDisabled Kind = "channel_disabled"
	// ChannelRecovered fires when a probe restores an auto-disabled channel.
	ChannelRecovered Kind = "channel_recovered"
)

// Notifier delivers throttled JSON notifications to a configured endpoint.
// A zero-throttle URL disables delivery entirely.
type Notifier struct {
	client   *http.Client
	mu       sync.Mutex
	url      string
	throttle time.Duration
	lastSent map[string]time.Time
	now      func() time.Time

	// Alert channels (multi-channel matrix).
	alert AlertConfig
	// alertSent coalesces alert signatures within the cooldown window.
	alertSent map[string]time.Time
}

// AlertConfig is the multi-channel alert matrix (Metapi-inspired). Empty
// fields disable their channel.
type AlertConfig struct {
	WebhookURL       string `json:"webhook_url,omitempty"`
	BarkURL          string `json:"bark_url,omitempty"`
	ServerChanKey    string `json:"serverchan_key,omitempty"`
	TelegramBotToken string `json:"telegram_bot_token,omitempty"`
	TelegramChatID   string `json:"telegram_chat_id,omitempty"`
	SMTPHost         string `json:"smtp_host,omitempty"`
	SMTPPort         int    `json:"smtp_port,omitempty"`
	SMTPUser         string `json:"smtp_user,omitempty"`
	SMTPPassword     string `json:"smtp_password,omitempty"`
	SMTPFrom         string `json:"smtp_from,omitempty"`
	SMTPTo           string `json:"smtp_to,omitempty"`
	CooldownSeconds  int    `json:"cooldown_seconds,omitempty"`
	// DailySummaryEnabled gates the scheduled daily digest.
	DailySummaryEnabled bool `json:"daily_summary_enabled,omitempty"`
}

// New creates a Notifier. url "" disables delivery; throttle <= 0 means every
// event is delivered (no coalescing).
func New(url string, throttle time.Duration) *Notifier {
	return &Notifier{
		client:    &http.Client{Timeout: 8 * time.Second},
		url:       url,
		throttle:  throttle,
		lastSent:  make(map[string]time.Time),
		alertSent: make(map[string]time.Time),
		now:       time.Now,
	}
}

// SetConfig hot-reloads the endpoint and throttle window.
func (n *Notifier) SetConfig(url string, throttle time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.url = url
	n.throttle = throttle
	if throttle <= 0 {
		// A disabled/zero throttle never coalesces; clear history.
		n.lastSent = make(map[string]time.Time)
	}
}

// Enabled reports whether delivery is configured.
func (n *Notifier) Enabled() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.url != ""
}

// HasChannel reports whether at least one alert delivery channel is
// configured (legacy webhook URL or any channel of the alert matrix). The
// daily digest uses it to avoid recording undeliverable runs and retrying
// into the void when no channel is set up.
func (n *Notifier) HasChannel() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := n.alert
	return n.url != "" || c.WebhookURL != "" || c.BarkURL != "" || c.ServerChanKey != "" ||
		(c.TelegramBotToken != "" && c.TelegramChatID != "") ||
		(c.SMTPHost != "" && c.SMTPTo != "")
}

// SetAlertConfig hot-reloads the multi-channel alert matrix.
func (n *Notifier) SetAlertConfig(cfg AlertConfig) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.alert = cfg
}

// AlertLevel is the alert severity.
type AlertLevel string

const (
	AlertInfo    AlertLevel = "info"
	AlertWarning AlertLevel = "warning"
	AlertError   AlertLevel = "error"
)

// AlertResult reports the outcome of a SendAlert attempt. Reason is empty on
// success and otherwise carries a short per-channel diagnosis (e.g.
// "telegram: HTTP 400: ..." or "cooldown_suppressed") so callers can persist
// why an alert was not delivered instead of a generic "delivery_failed".
type AlertResult struct {
	Delivered bool
	Reason    string
}

// SendAlert delivers a titled alert to every configured channel (webhook,
// bark, serverchan, telegram, smtp) with content-signature cooldown. Returns
// true when at least one channel accepted delivery. Failures are logged, never
// propagated.
func (n *Notifier) SendAlert(ctx context.Context, level AlertLevel, title, message string) bool {
	return n.SendAlertResult(ctx, level, title, message).Delivered
}

// SendAlertResult is SendAlert plus a short diagnosis of why nothing was
// delivered. A cooldown-suppressed alert is reported separately from a real
// failure so alert_events does not label an intentional skip as an error.
func (n *Notifier) SendAlertResult(ctx context.Context, level AlertLevel, title, message string) AlertResult {
	n.mu.Lock()
	cfg := n.alert
	cooldown := time.Duration(cfg.CooldownSeconds) * time.Second
	sig := ""
	if cooldown > 0 {
		sig = strings.ToLower(string(level)) + "||" + title + "||" + message
		now := n.now()
		if last, ok := n.alertSent[sig]; ok && now.Sub(last) < cooldown {
			n.mu.Unlock()
			return AlertResult{Reason: "cooldown_suppressed"}
		}
	}
	cfgURL := n.url // legacy single-webhook channel still applies
	n.mu.Unlock()

	delivered := &atomic.Bool{}
	var reasonsMu sync.Mutex
	var reasons []string
	var wg sync.WaitGroup
	send := func(name string, fn func() error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := fn()
			var retryable retryableDeliveryError
			if err != nil && errors.As(err, &retryable) && ctx.Err() == nil {
				// A transient failure (connection reset, upstream 5xx, 429)
				// used to lose the alert permanently: alert_events stored
				// delivered=false + delivery_error and nothing ever retried it
				// (production hit this with a Telegram TCP reset). Wait briefly
				// and try once more; permanent errors such as HTTP 400 "chat not
				// found" are not retried.
				select {
				case <-ctx.Done():
				case <-time.After(retryable.retryDelay()):
				}
				if ctx.Err() == nil {
					err = fn()
				}
			}
			if err == nil {
				delivered.Store(true)
				return
			}
			reasonsMu.Lock()
			reasons = append(reasons, name+": "+clipReason(maskDeliverySecrets(err.Error(), cfg, cfgURL)))
			reasonsMu.Unlock()
		}()
	}

	if cfgURL != "" || cfg.WebhookURL != "" {
		send("webhook", func() error {
			return n.deliverWebhook(ctx, cfgURL, cfg.WebhookURL, level, title, message)
		})
	}
	if cfg.BarkURL != "" {
		send("bark", func() error {
			return n.deliverBark(ctx, cfg.BarkURL, title, message)
		})
	}
	if cfg.ServerChanKey != "" {
		send("serverchan", func() error {
			return n.deliverServerChan(ctx, cfg.ServerChanKey, title, message)
		})
	}
	if cfg.TelegramBotToken != "" && cfg.TelegramChatID != "" {
		send("telegram", func() error {
			return n.deliverTelegram(ctx, cfg.TelegramBotToken, cfg.TelegramChatID, title, message)
		})
	}
	if cfg.SMTPHost != "" && cfg.SMTPTo != "" {
		send("smtp", func() error {
			return n.deliverSMTP(cfg, title, message)
		})
	}
	wg.Wait()
	// Only a delivery that actually reached a channel arms the cooldown; a
	// transient failure must not swallow subsequent alerts inside the window.
	if delivered.Load() && cooldown > 0 {
		n.mu.Lock()
		now := n.now()
		n.alertSent[sig] = now
		// Drop entries whose cooldown has already elapsed. They no longer
		// suppress anything, and without this the map grows without bound on a
		// long-running process that emits many distinct alert messages.
		for k, ts := range n.alertSent {
			if now.Sub(ts) >= cooldown {
				delete(n.alertSent, k)
			}
		}
		n.mu.Unlock()
	}
	if delivered.Load() {
		return AlertResult{Delivered: true}
	}
	if len(reasons) == 0 {
		return AlertResult{Reason: "no_channel"}
	}
	sort.Strings(reasons)
	return AlertResult{Reason: clipReason(strings.Join(reasons, "; "))}
}

// deliveryRetryDelay is how long SendAlertResult waits before the single retry
// of a transient delivery failure.
const deliveryRetryDelay = 500 * time.Millisecond

// maxDeliveryRetryAfter bounds an upstream Retry-After hint so a misbehaving
// endpoint can never park the alert goroutine for minutes. Callers pass a
// background/job context; a 15s wait is acceptable, a 120s one is not.
const maxDeliveryRetryAfter = 15 * time.Second

// redactDeliveryURL keeps only scheme+host from a delivery URL. Telegram puts
// the bot token in the path (/bot<token>/sendMessage), ServerChan puts its key
// in the path, and Bark/custom webhooks commonly carry credentials in the path
// or query string, so any URL echoed in a transport error must be stripped
// before it is logged or stored in alert_events.delivery_error (which is shown
// in the console). Production hit this: a Telegram TCP reset persisted the bot
// token verbatim in delivery_error.
func redactDeliveryURL(raw string) string {
	if raw == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "(redacted)"
	}
	return u.Scheme + "://" + u.Host
}

// redactURLTransportError rewrites a *url.Error (from http.Client.Do or
// http.NewRequest) so its URL is host-only while the underlying cause is kept.
func redactURLTransportError(err error) error {
	if err == nil {
		return nil
	}
	var uerr *url.Error
	if !errors.As(err, &uerr) {
		return err
	}
	return &url.Error{Op: uerr.Op, URL: redactDeliveryURL(uerr.URL), Err: uerr.Err}
}

// maskDeliverySecrets is a second line of defense: even if some delivery path
// or future channel leaks a configured secret outside a *url.Error, mask any
// literal occurrence of the alert secrets before the reason is stored.
func maskDeliverySecrets(s string, cfg AlertConfig, legacyWebhookURL string) string {
	secrets := []string{
		cfg.TelegramBotToken,
		cfg.ServerChanKey,
		cfg.SMTPPassword,
		cfg.WebhookURL,
		legacyWebhookURL,
		cfg.BarkURL,
	}
	for _, secret := range secrets {
		if secret != "" {
			s = strings.ReplaceAll(s, secret, "[redacted]")
		}
	}
	return s
}

// retryableDeliveryError marks a delivery failure worth retrying once:
// connection-level errors and upstream 5xx/429 responses. Permanent failures
// (bad token, chat not found, malformed payload) are returned unwrapped.
type retryableDeliveryError struct {
	err error
	// after is an upstream-supplied retry hint (HTTP Retry-After header or
	// Telegram's parameters.retry_after). Zero means fall back to the built-in
	// deliveryRetryDelay.
	after time.Duration
}

func (e retryableDeliveryError) Error() string { return e.err.Error() }
func (e retryableDeliveryError) Unwrap() error { return e.err }

// retryDelay is how long to wait before the single replay: the upstream hint
// when it asks for longer than the built-in delay, clamped to
// maxDeliveryRetryAfter so one delivery can never block the alert goroutine.
func (e retryableDeliveryError) retryDelay() time.Duration {
	d := deliveryRetryDelay
	if e.after > d {
		d = e.after
	}
	if d > maxDeliveryRetryAfter {
		d = maxDeliveryRetryAfter
	}
	return d
}

// retryAfterFromResponse extracts an upstream rate-limit retry hint. Telegram
// answers 429 with parameters.retry_after (seconds), and many webhook endpoints
// send a Retry-After header. Honoring it matters because alert bursts are
// exactly when rate limits fire: replaying a fixed 500ms after a 429 that asked
// for 5-30s just earns a second 429 and the alert is dropped.
func retryAfterFromResponse(resp *http.Response, body string) time.Duration {
	if resp == nil {
		return 0
	}
	if h := strings.TrimSpace(resp.Header.Get("Retry-After")); h != "" {
		if secs, err := strconv.Atoi(h); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
	}
	if resp.StatusCode == http.StatusTooManyRequests && body != "" {
		var payload struct {
			Parameters struct {
				RetryAfter int `json:"retry_after"`
			} `json:"parameters"`
		}
		if json.Unmarshal([]byte(body), &payload) == nil && payload.Parameters.RetryAfter > 0 {
			return time.Duration(payload.Parameters.RetryAfter) * time.Second
		}
	}
	return 0
}

func retryableDeliveryStatus(status int) bool {
	return status >= 500 || status == http.StatusTooManyRequests
}

// clipReason keeps a delivery diagnosis short enough for alert_events rows and
// the dashboard panel.
func clipReason(s string) string {
	r := []rune(strings.TrimSpace(s))
	const maxRunes = 240
	if len(r) <= maxRunes {
		return string(r)
	}
	return string(r[:maxRunes]) + "…"
}

func (n *Notifier) deliverWebhook(ctx context.Context, legacyURL, alertURL string, level AlertLevel, title, message string) error {
	target := alertURL
	if target == "" {
		target = legacyURL
	}
	payload, err := json.Marshal(map[string]any{
		"level":     level,
		"title":     title,
		"message":   message,
		"timestamp": n.now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		return fmt.Errorf("encode payload: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build request: %w", redactURLTransportError(err))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "meta-gateway-alert/1")
	resp, err := n.client.Do(req)
	if err != nil {
		err = redactURLTransportError(err)
		log.Printf("alert: webhook %s: %v", title, err)
		return retryableDeliveryError{err: err}
	}
	defer drainResponseBody(resp)
	if resp.StatusCode >= 300 {
		body := errBody(resp)
		log.Printf("alert: webhook %s: HTTP %d: %s", title, resp.StatusCode, body)
		httpErr := fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
		if retryableDeliveryStatus(resp.StatusCode) {
			return retryableDeliveryError{err: httpErr, after: retryAfterFromResponse(resp, body)}
		}
		return httpErr
	}
	return nil
}

func (n *Notifier) deliverBark(ctx context.Context, barkURL, title, message string) error {
	target := strings.TrimRight(barkURL, "/") + "/" + url.PathEscape(title) + "/" + url.PathEscape(message)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return fmt.Errorf("build request: %w", redactURLTransportError(err))
	}
	resp, err := n.client.Do(req)
	if err != nil {
		err = redactURLTransportError(err)
		log.Printf("alert: bark %s: %v", title, err)
		return retryableDeliveryError{err: err}
	}
	defer drainResponseBody(resp)
	if resp.StatusCode >= 300 {
		body := errBody(resp)
		log.Printf("alert: bark %s: HTTP %d: %s", title, resp.StatusCode, body)
		httpErr := fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
		if retryableDeliveryStatus(resp.StatusCode) {
			return retryableDeliveryError{err: httpErr, after: retryAfterFromResponse(resp, body)}
		}
		return httpErr
	}
	return nil
}

func (n *Notifier) deliverServerChan(ctx context.Context, key, title, message string) error {
	form := url.Values{}
	form.Set("title", title)
	form.Set("desp", message)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://sctapi.ftqq.com/"+key+".send", strings.NewReader(form.Encode()))
	if err != nil {
		return fmt.Errorf("build request: %w", redactURLTransportError(err))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := n.client.Do(req)
	if err != nil {
		err = redactURLTransportError(err)
		log.Printf("alert: serverchan %s: %v", title, err)
		return retryableDeliveryError{err: err}
	}
	defer drainResponseBody(resp)
	if resp.StatusCode >= 300 {
		body := errBody(resp)
		log.Printf("alert: serverchan %s: HTTP %d: %s", title, resp.StatusCode, body)
		httpErr := fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
		if retryableDeliveryStatus(resp.StatusCode) {
			return retryableDeliveryError{err: httpErr, after: retryAfterFromResponse(resp, body)}
		}
		return httpErr
	}
	return nil
}

func (n *Notifier) deliverTelegram(ctx context.Context, botToken, chatID, title, message string) error {
	payload, _ := json.Marshal(map[string]any{
		"chat_id": chatID,
		"text":    title + "\n" + message,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.telegram.org/bot"+botToken+"/sendMessage", bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build request: %w", redactURLTransportError(err))
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.client.Do(req)
	if err != nil {
		err = redactURLTransportError(err)
		log.Printf("alert: telegram %s: %v", title, err)
		return retryableDeliveryError{err: err}
	}
	defer drainResponseBody(resp)
	if resp.StatusCode >= 300 {
		body := errBody(resp)
		log.Printf("alert: telegram %s: HTTP %d: %s", title, resp.StatusCode, body)
		httpErr := fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
		if retryableDeliveryStatus(resp.StatusCode) {
			return retryableDeliveryError{err: httpErr, after: retryAfterFromResponse(resp, body)}
		}
		return httpErr
	}
	return nil
}

// errBody returns a short, log-friendly excerpt of a failed response body
// (e.g. Telegram's {"ok":false,"description":"chat not found"}). A non-2xx
// delivery used to return false silently, so a revoked token or blocked chat
// made alerts disappear without a trace in the logs.
func errBody(resp *http.Response) string {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
	return strings.TrimSpace(string(body))
}

// maxAlertDrainBytes caps how much of a (successful) delivery response body we
// read just to let the transport recycle the connection. Alert endpoints answer
// with a tiny ack; the cap only guards against a misbehaving/huge body.
const maxAlertDrainBytes = 64 << 10

// drainResponseBody reads and discards a bounded remainder of the response body
// before closing it. Go's HTTP transport only returns a keep-alive connection to
// the idle pool once the body has been read to EOF; closing without draining
// forces the connection to be torn down. The alert path used to close every
// response without draining, so each alert (and each retry) opened a fresh
// TCP+TLS connection and left a socket in TIME_WAIT. Alerts burst precisely
// during an outage — many channels failing at once — so that churn lands exactly
// when the box is already under stress. Draining lets consecutive deliveries to
// the same endpoint reuse one connection instead.
func drainResponseBody(resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxAlertDrainBytes))
	_ = resp.Body.Close()
}

// smtpDialTimeout bounds the TCP connect; smtpSessionTimeout bounds the whole
// SMTP conversation (HELO/AUTH/DATA), which smtp.SendMail leaves unbounded and
// would otherwise block the synchronous alert path for minutes on a black-hole
// server.
const (
	smtpDialTimeout    = 10 * time.Second
	smtpSessionTimeout = 15 * time.Second
)

func (n *Notifier) deliverSMTP(cfg AlertConfig, title, message string) error {
	port := cfg.SMTPPort
	if port == 0 {
		port = 587
	}
	addr := net.JoinHostPort(cfg.SMTPHost, strconv.Itoa(port))
	body := "From: " + cfg.SMTPFrom + "\r\n" +
		"To: " + cfg.SMTPTo + "\r\n" +
		"Subject: [meta-gateway] " + title + "\r\n" +
		"Content-Type: text/plain; charset=UTF-8\r\n\r\n" +
		message
	conn, err := net.DialTimeout("tcp", addr, smtpDialTimeout)
	if err != nil {
		log.Printf("alert: smtp %s: %v", title, err)
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(smtpSessionTimeout))
	client, err := smtp.NewClient(conn, cfg.SMTPHost)
	if err != nil {
		log.Printf("alert: smtp %s: %v", title, err)
		return err
	}
	defer client.Close()
	if cfg.SMTPUser != "" || cfg.SMTPPassword != "" {
		auth := smtp.PlainAuth("", cfg.SMTPUser, cfg.SMTPPassword, cfg.SMTPHost)
		if err := client.Auth(auth); err != nil {
			log.Printf("alert: smtp %s: %v", title, err)
			return err
		}
	}
	if err := client.Mail(cfg.SMTPFrom); err != nil {
		log.Printf("alert: smtp %s: %v", title, err)
		return err
	}
	if err := client.Rcpt(cfg.SMTPTo); err != nil {
		log.Printf("alert: smtp %s: %v", title, err)
		return err
	}
	writer, err := client.Data()
	if err != nil {
		log.Printf("alert: smtp %s: %v", title, err)
		return err
	}
	if _, err := writer.Write([]byte(body)); err != nil {
		log.Printf("alert: smtp %s: %v", title, err)
		return err
	}
	if err := writer.Close(); err != nil {
		log.Printf("alert: smtp %s: %v", title, err)
		return err
	}
	if err := client.Quit(); err != nil {
		log.Printf("alert: smtp %s: %v", title, err)
		return err
	}
	return nil
}

// Event is the JSON payload delivered to the endpoint.
type Event struct {
	Event       Kind   `json:"event"`
	ChannelID   int64  `json:"channel_id"`
	ChannelName string `json:"channel_name,omitempty"`
	Detail      string `json:"detail,omitempty"`
	Time        string `json:"time"`
}

// Notify sends one throttled event for the channel. It returns true when the
// event was actually delivered (or queued), false when it was coalesced by the
// throttle window or disabled. Delivery is asynchronous and failures are
// logged, never propagated.
func (n *Notifier) Notify(ctx context.Context, kind Kind, channelID int64, channelName, detail string) bool {
	n.mu.Lock()
	url := n.url
	throttle := n.throttle
	if url == "" {
		n.mu.Unlock()
		return false
	}
	key := string(kind) + fmt.Sprintf("|%d", channelID)
	now := n.now()
	if throttle > 0 {
		if last, ok := n.lastSent[key]; ok && now.Sub(last) < throttle {
			n.mu.Unlock()
			return false
		}
	}
	n.mu.Unlock()

	payload, err := json.Marshal(Event{
		Event:       kind,
		ChannelID:   channelID,
		ChannelName: channelName,
		Detail:      detail,
		Time:        now.UTC().Format(time.RFC3339),
	})
	if err != nil {
		log.Printf("webhook: marshal event: %v", err)
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		log.Printf("webhook: new request: %v", err)
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "meta-gateway-webhook/1")
	go func() {
		resp, err := n.client.Do(req)
		if err != nil {
			log.Printf("webhook: deliver %s channel=%d: %v", kind, channelID, err)
			return
		}
		defer drainResponseBody(resp)
		if resp.StatusCode >= 300 {
			log.Printf("webhook: deliver %s channel=%d: status %d", kind, channelID, resp.StatusCode)
			return
		}
		// Only a successful delivery arms the throttle window; a transient
		// failure must not swallow subsequent events for this channel.
		if throttle > 0 {
			n.mu.Lock()
			n.lastSent[key] = n.now()
			n.mu.Unlock()
		}
	}()
	return true
}
