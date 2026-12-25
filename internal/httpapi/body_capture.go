package httpapi

import (
	"bytes"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
)

// bodyCaptureSettings is the optional request/response body capture wiring.
type bodyCaptureSettings struct {
	mu            sync.Mutex
	mode          string // off | failures_only | all
	maxBytes      int64
	retentionDays int
	lastPrune     time.Time
}

func (b *bodyCaptureSettings) enabled() bool {
	return b != nil && b.mode != "" && b.mode != "off"
}

func (b *bodyCaptureSettings) pruneDue(now time.Time) (time.Time, bool) {
	if b == nil || b.retentionDays <= 0 {
		return time.Time{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.lastPrune.IsZero() && now.Sub(b.lastPrune) < time.Hour {
		return time.Time{}, false
	}
	b.lastPrune = now
	return now.Add(-time.Duration(b.retentionDays) * 24 * time.Hour), true
}

// SetBodyCapture installs the configured body-capture mode. maxBytes caps each
// stored request or response body; retentionDays <= 0 disables pruning.
func (h *RelayHandler) SetBodyCapture(mode string, maxBytes int64, retentionDays int) {
	mode = strings.ToLower(strings.TrimSpace(mode))
	if mode == "" || mode == "off" {
		h.bodyCapture = nil
		return
	}
	if maxBytes <= 0 {
		maxBytes = 32 << 10
	}
	h.bodyCapture = &bodyCaptureSettings{mode: mode, maxBytes: maxBytes, retentionDays: retentionDays}
}

// handleBodyCaptureConfig exposes the current capture settings so the console
// can tell operators whether bodies will be stored and how big/old they can be.
func (h *RelayHandler) handleBodyCaptureConfig(w http.ResponseWriter, r *http.Request) {
	resp := map[string]any{
		"mode":           "off",
		"max_bytes":      int64(0),
		"retention_days": 0,
	}
	if h.bodyCapture != nil {
		resp["mode"] = h.bodyCapture.mode
		resp["max_bytes"] = h.bodyCapture.maxBytes
		resp["retention_days"] = h.bodyCapture.retentionDays
	}
	writeJSON(w, http.StatusOK, resp)
}

// bodyCaptureWriter tees the relay response into a bounded buffer, keeping a
// prefix when the body overflows instead of discarding the whole capture.
type bodyCaptureWriter struct {
	http.ResponseWriter
	limit     int64
	buf       bytes.Buffer
	status    int
	truncated bool
}

func (b *bodyCaptureWriter) WriteHeader(status int) {
	if b.status == 0 {
		b.status = status
	}
	b.ResponseWriter.WriteHeader(status)
}

func (b *bodyCaptureWriter) Write(p []byte) (int, error) {
	if b.status == 0 {
		b.status = http.StatusOK
	}
	if !b.truncated && b.limit > 0 {
		remaining := b.limit - int64(b.buf.Len())
		if remaining > 0 {
			if int64(len(p)) <= remaining {
				b.buf.Write(p)
			} else {
				b.buf.Write(p[:remaining])
				b.truncated = true
			}
		} else {
			b.truncated = true
		}
	}
	return b.ResponseWriter.Write(p)
}

func (b *bodyCaptureWriter) Flush() {
	if f, ok := b.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (b *bodyCaptureWriter) Unwrap() http.ResponseWriter { return b.ResponseWriter }

func truncateUTF8Prefix(s string, maxBytes int64) (string, bool) {
	if maxBytes <= 0 || int64(len(s)) <= maxBytes {
		return s, false
	}
	cut := int(maxBytes)
	// Do not leave a dangling UTF-8 continuation byte at the cut point.
	for cut > 0 && (s[cut]&0xC0) == 0x80 {
		cut--
	}
	return s[:cut], true
}

// recordCapturedBody persists the captured bodies according to the configured
// mode. failures_only stores anything that was not a clean 2xx delivery.
func (h *RelayHandler) recordCapturedBody(bw *bodyCaptureWriter, outcome, requestID, path, model string, stream bool, requestBody []byte, result *relay.Result, meta *proxy.AttemptMeta) {
	if h.bodyCapture == nil || !h.bodyCapture.enabled() || h.db == nil || h.db.ProxyLog == nil {
		return
	}
	if bw == nil {
		return
	}
	status := bw.status
	if status == 0 && result != nil {
		status = result.StatusCode
	}
	okDelivery := outcome == "ok" && (result == nil || result.Err == nil) && status >= 200 && status < 300
	if h.bodyCapture.mode == "failures_only" && okDelivery {
		return
	}
	maxBytes := h.bodyCapture.maxBytes
	// Redact secrets (bearer keys, sk-…, api_key/token fields, bot tokens) before
	// the raw bytes are persisted, so debug captures and their backups never
	// retain live credentials.
	reqText, reqTrunc := truncateUTF8Prefix(redactCapturedBody(string(requestBody)), maxBytes)
	respText, respTrunc := truncateUTF8Prefix(redactCapturedBody(bw.buf.String()), maxBytes)
	row := &store.ProxyLogBody{
		RequestID:         requestID,
		Path:              path,
		Model:             model,
		Stream:            stream,
		RequestBody:       reqText,
		ResponseBody:      respText,
		RequestTruncated:  reqTrunc,
		ResponseTruncated: respTrunc || bw.truncated,
	}
	if meta != nil {
		row.LogID = meta.AttemptLogID
	}
	if row.LogID == 0 && result != nil {
		row.LogID = result.AttemptLogID
	}
	if _, err := h.db.ProxyLog.InsertBody(row); err != nil {
		log.Printf("relay: capture body request_id=%s: %v", requestID, err)
		return
	}
	if cutoff, due := h.bodyCapture.pruneDue(time.Now()); due {
		if n, err := h.db.ProxyLog.DeleteBodiesBefore(cutoff); err != nil {
			log.Printf("relay: prune captured bodies: %v", err)
		} else if n > 0 {
			log.Printf("relay: pruned %d captured bodies older than %s", n, cutoff.Format(time.RFC3339))
		}
	}
}
