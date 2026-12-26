package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/textclip"
	"github.com/lan/meta-gateway/internal/usage"
)

// detailSuffix renders an error for proxy_logs.error_detail: masked (the column
// is served to members and the text may quote an upstream URL or API key) and
// clipped, so one pathological error cannot balloon the row. Returns "" when
// there is nothing to say.
func detailSuffix(err error) string {
	if err == nil {
		return ""
	}
	text := proxy.RedactSecrets(err.Error())
	cut, clipped := textclip.Bytes(text, 300)
	if clipped {
		return ": " + cut + "…"
	}
	return ": " + cut
}

// observedWriter tracks the status and first write error so a broken stream
// is not mistaken for success. For SSE responses it also sniffs the byte
// stream for a protocol-level terminal signal (finish_reason / stop_reason /
// [DONE] / message_stop / response.completed): clients commonly close the
// socket right after receiving the terminal event, which used to be recorded
// as "canceled" even though the upstream answer was complete.
type observedWriter struct {
	http.ResponseWriter
	status      int
	writeErr    error
	sniffSSE    bool
	tail        []byte
	sawTerminal atomic.Bool
	// sawFailure records a protocol-level *failed* terminal event
	// (Responses API response.failed). Unlike sawTerminal it must never make
	// the attempt count as completed, but it does end the SSE stream: no
	// generic stream_interrupted error frame may be appended after it.
	sawFailure atomic.Bool
}

// WriteHeader records the status. Write records errors and, when sniffSSE is
// set, scans the chunk for an SSE terminal marker.
func (w *observedWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}
func (w *observedWriter) Write(data []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	n, err := w.ResponseWriter.Write(data)
	if err != nil {
		w.writeErr = err
	}
	if w.sniffSSE && !w.sawTerminal.Load() && !w.sawFailure.Load() {
		w.scanTerminal(data)
	}
	return n, err
}
func (w *observedWriter) Flush()                      { _ = http.NewResponseController(w.ResponseWriter).Flush() }
func (w *observedWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// scanTerminal keeps a small tail so a marker split across two Write calls is
// still recognised, then tests the window for SSE terminal signals.
func (w *observedWriter) scanTerminal(data []byte) {
	window := data
	if len(w.tail) > 0 {
		window = make([]byte, 0, len(w.tail)+len(data))
		window = append(window, w.tail...)
		window = append(window, data...)
	}
	if sseFailureSignal(window) {
		w.sawFailure.Store(true)
		w.tail = nil
		return
	}
	if sseTerminalSignal(window) {
		w.sawTerminal.Store(true)
		w.tail = nil
		return
	}
	const keep = 64
	if len(window) > keep {
		window = window[len(window)-keep:]
	}
	w.tail = append(w.tail[:0], window...)
}

// sseTerminalSignal reports whether the SSE window contains a normal stream
// completion marker. It recognises OpenAI chat/completions (a `data: [DONE]`
// line or a non-null finish_reason), Anthropic messages (message_stop event or
// a non-null stop_reason) and the Responses API (response.completed /
// response.incomplete events). Markers are matched as SSE event lines / JSON
// `type` fields instead of bare substrings: model content can legitimately
// mention "[DONE]" or "response.completed" (e.g. when discussing SSE), and a
// bare substring match would mark the stream complete early and mask a real
// truncation.
func sseTerminalSignal(buf []byte) bool {
	if sseDataDone(buf) ||
		sseEventPresent(buf, "message_stop") ||
		sseEventPresent(buf, "response.completed") ||
		sseEventPresent(buf, "response.incomplete") ||
		jsonStringFieldValue(buf, "type", "message_stop") ||
		jsonStringFieldValue(buf, "type", "response.completed") ||
		jsonStringFieldValue(buf, "type", "response.incomplete") {
		return true
	}
	return jsonStringFieldPresent(buf, "finish_reason") || jsonStringFieldPresent(buf, "stop_reason")
}

// sseFailureSignal reports whether the SSE window contains a protocol-level
// failed event: a Responses API response.failed, an Anthropic `error` event
// (data {"type":"error",...}), or an OpenAI-style in-stream error frame
// (data {"error":{...}}). Translation layers emit these on truncation or
// upstream errors, so the delivery layer has to count them as failed
// terminals instead of appending yet another stream_interrupted frame after
// them. Scanning the raw bytes is safe only for quoted JSON structure: real
// content lives inside JSON strings where quotes are escaped
// (\"error\":{, \"type\":\"error\"). The Responses failed marker used to be a
// bare "response.failed" substring, which model output about the Responses
// API could trigger, turning a healthy stream into a recorded failure.
func sseFailureSignal(buf []byte) bool {
	return sseEventPresent(buf, "response.failed") ||
		jsonStringFieldValue(buf, "type", "response.failed") ||
		jsonStringFieldValue(buf, "type", "error") ||
		bytes.Contains(buf, []byte(`"error":{`)) ||
		bytes.Contains(buf, []byte(`"error": {`))
}

// sseDataDone reports whether the buffer has an SSE data line whose whole
// payload is the OpenAI [DONE] sentinel.
func sseDataDone(buf []byte) bool {
	for _, line := range bytes.Split(buf, []byte("\n")) {
		line = bytes.TrimSpace(line)
		if !bytes.HasPrefix(line, []byte("data:")) {
			continue
		}
		if bytes.Equal(bytes.TrimSpace(line[len("data:"):]), []byte("[DONE]")) {
			return true
		}
	}
	return false
}

// sseEventPresent reports whether the buffer contains an SSE `event: <name>`
// line at the start of a line (optionally without the space after the colon).
func sseEventPresent(buf []byte, name string) bool {
	needle := []byte("event:")
	rest := buf
	base := 0
	for {
		i := bytes.Index(rest, needle)
		if i < 0 {
			return false
		}
		if i+base == 0 || buf[i+base-1] == '\n' || buf[i+base-1] == '\r' {
			line := bytes.TrimLeft(rest[i+len(needle):], " \t")
			if bytes.HasPrefix(line, []byte(name)) {
				tail := line[len(name):]
				if len(tail) == 0 || tail[0] == '\n' || tail[0] == '\r' || tail[0] == ' ' || tail[0] == '\t' {
					return true
				}
			}
		}
		base += i + len(needle)
		rest = rest[i+len(needle):]
	}
}

// jsonStringFieldValue reports whether the buffer contains `"field" : "value"`
// (whitespace tolerant around the colon).
func jsonStringFieldValue(buf []byte, field, value string) bool {
	needle := []byte(`"` + field + `"`)
	valueNeedle := []byte(`"` + value + `"`)
	for {
		i := bytes.Index(buf, needle)
		if i < 0 {
			return false
		}
		rest := bytes.TrimLeft(buf[i+len(needle):], " \t\r\n")
		if len(rest) > 0 && rest[0] == ':' {
			rest = bytes.TrimLeft(rest[1:], " \t\r\n")
			if bytes.HasPrefix(rest, valueNeedle) {
				return true
			}
		}
		buf = buf[i+len(needle):]
	}
}

// jsonStringFieldPresent reports whether the buffer contains `"field" : "..."`,
// i.e. the field with a non-null string value.
func jsonStringFieldPresent(buf []byte, field string) bool {
	needle := []byte(`"` + field + `"`)
	for {
		i := bytes.Index(buf, needle)
		if i < 0 {
			return false
		}
		rest := bytes.TrimLeft(buf[i+len(needle):], " \t\r\n")
		if len(rest) > 0 && rest[0] == ':' {
			rest = bytes.TrimLeft(rest[1:], " \t\r\n")
			if len(rest) > 0 && rest[0] == '"' {
				return true
			}
		}
		buf = buf[i+len(needle):]
	}
}

type observedBody struct {
	io.ReadCloser
	readFailed atomic.Bool
}

func (b *observedBody) Read(data []byte) (int, error) {
	n, err := b.ReadCloser.Read(data)
	if err != nil && !errors.Is(err, io.EOF) {
		b.readFailed.Store(true)
	}
	return n, err
}

// streamInterruptedSSEFrame is appended to a streamed response that ended
// without a protocol terminal signal (clean EOF after partial content, a
// stalled upstream read, a dropped upstream). OpenAI-compatible SDKs raise an
// in-stream {"error": ...} object as an exception, so the client learns the
// answer is incomplete instead of treating the cut-off text as finished. The
// numeric "status": 502 matters to clients that classify in-stream errors by
// HTTP status (aionrs reads error.code/error.status, 400-599): without it the
// frame falls into an unknown-upstream-error bucket that is never retried.
var streamInterruptedSSEFrame = []byte(`data: {"error":{"message":"upstream stream ended before completion","type":"server_error","code":"stream_interrupted","status":502,"param":null}}` + "\n\n")

// streamInterruptedAnthropicFrame is the same interruption notice for a native
// /v1/messages client. Anthropic-style SSE clients match `event: error` and a
// {"type":"error","error":{...}} envelope; handing them an OpenAI-shaped
// `data: {"error":...}` frame is ignored by the SDK stream decoder, so the
// clipped answer could look like a normal end.
var streamInterruptedAnthropicFrame = []byte("event: error\n" +
	`data: {"type":"error","error":{"type":"api_error","message":"upstream stream ended before completion"}}` + "\n\n")

// streamInterruptedResponsesFrame is the same notice for a /v1/responses
// client. The Responses API reports mid-stream failures as an `event: error`
// whose data carries type/code/message/param (there is no choices-based
// `{"error":...}` chat frame in that protocol).
var streamInterruptedResponsesFrame = []byte("event: error\n" +
	`data: {"type":"error","code":"stream_interrupted","message":"upstream stream ended before completion","param":null}` + "\n\n")

// streamInterruptedMessage renders the interruption reason shown to the
// client. The server-side correlation id is appended because the frame body is
// the only part of a broken stream the end user ever sees: a chat UI that has
// no access to response headers can still quote "request_id=..." back, and one
// proxy_logs lookup then yields the channel, upstream model, attempt and
// captured bodies for exactly that request. Without it a "the answer cut off
// again" report can only be matched by timestamp and model.
const interruptionMessage = "upstream stream ended before completion"

func streamInterruptedMessage(requestID string) string {
	id := auditRequestID(requestID)
	if id == "" {
		return interruptionMessage
	}
	return interruptionMessage + " (request_id=" + id + ")"
}

// quoteJSONString quotes a value for the hand-assembled JSON frames below. The
// ids are ASCII-clean (boundRequestID rejects anything else before chi mints or
// accepts one), but the frames are text literals, so quote them properly.
func quoteJSONString(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		return `""`
	}
	return string(b)
}

// streamInterruptedFrame picks the interruption notice that matches the
// client's wire protocol. Translated paths already emit their own protocol
// failure event, so this only matters for pass-through streams (Anthropic
// upstream on /v1/messages, Responses upstream on /v1/responses) and the
// default OpenAI chat/completions surface.
//
// With an empty correlation id the pre-rendered payloads above are reused, so
// the common no-header case costs no allocation.
func streamInterruptedFrame(req proxy.Request, requestID string) []byte {
	id := auditRequestID(requestID)
	if id == "" {
		switch {
		case req.DownstreamProtocol == "anthropic":
			return streamInterruptedAnthropicFrame
		case req.OpenAIPath == "responses":
			return streamInterruptedResponsesFrame
		default:
			return streamInterruptedSSEFrame
		}
	}
	msg := quoteJSONString(streamInterruptedMessage(id))
	var body string
	switch {
	case req.DownstreamProtocol == "anthropic":
		body = "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":" + msg + "}}\n\n"
	case req.OpenAIPath == "responses":
		body = "event: error\ndata: {\"type\":\"error\",\"code\":\"stream_interrupted\",\"message\":" + msg + ",\"param\":null}\n\n"
	default:
		body = "data: {\"error\":{\"message\":" + msg + ",\"type\":\"server_error\",\"code\":\"stream_interrupted\",\"status\":502,\"param\":null}}\n\n"
	}
	return []byte(body)
}

// Record final delivery separately from attempts: a recovered failover is one
// successful request, while a stream broken after HTTP 200 is not a success.
func (h *RelayHandler) writeObservedUpstreamResult(w http.ResponseWriter, ctx context.Context,
	req proxy.Request, meta *proxy.AttemptMeta, result *relay.Result, stream bool,
	onUsage func(usage.Tokens, int, int, int64), onProgress func(int64), onStreamError func(), estimate ...bool) (outcome string) {
	tracked := &observedWriter{ResponseWriter: w, sniffSSE: stream}
	// injectedInterrupted is set when the stream_interrupted frame below is
	// appended to the response. Our own frame contains `"error":{`, which the
	// SSE sniffer would otherwise read back as an upstream protocol error frame
	// and mislabel the failure as stream_error_frame instead of a silent
	// truncation (stream_interrupted).
	injectedInterrupted := false
	deliveryStart := time.Now()
	var body *observedBody
	if result != nil && result.Body != nil {
		body = &observedBody{ReadCloser: result.Body}
		result.Body = body
	}
	defer func() {
		outcome = "failed"
		// A completed SSE answer may still be followed by a client close or
		// writer error (the client got its terminal event and hung up), so a
		// sniffed terminal signal wins over the cancel/error heuristic. It is
		// also what distinguishes a finished stream from one that stopped
		// cleanly but without [DONE]/finish_reason (the old formula only let
		// read failures or cancels require it, so a silent truncation counted
		// as ok).
		terminal := tracked.sawTerminal.Load()
		failedEvent := tracked.sawFailure.Load() && !injectedInterrupted
		canceledErr := ctx != nil && errors.Is(ctx.Err(), context.Canceled) || tracked.writeErr != nil
		completed := tracked.status >= 200 && tracked.status < 300 && result != nil && result.Err == nil &&
			body != nil && !failedEvent && (!body.readFailed.Load() || terminal) && (!canceledErr || terminal) &&
			(!tracked.sniffSSE || terminal)
		// A protocol-level failure event (Responses response.failed) is a
		// terminal the client understands, but it is never a completed
		// attempt. A duplicate-reasoning stream is truncated on purpose (no
		// finish / [DONE]) so the client retries on another member; make sure
		// the attempt is recorded as a failure even if the client hung up
		// right after the guard dropped the fake content.
		if result != nil && result.StreamAnomaly {
			outcome = "failed"
		} else if completed {
			outcome = "ok"
		} else if failedEvent {
			outcome = "failed"
		} else if canceledErr {
			outcome = "canceled"
		}
		if h.db == nil || req.Probe || req.Diagnostic {
			return
		}
		routeID, memberID, channelID := int64(0), int64(0), int64(0)
		upstream := ""
		actualGroup := store.NormalizeMemberGroup(req.RouteGroup)
		if meta != nil {
			if meta.ResolvedModel != "" {
				req.Model = meta.ResolvedModel
			}
			routeID, memberID, channelID, upstream = meta.RouteID, meta.MemberID, meta.ChannelID, meta.UpstreamModel
			if meta.RouteGroup != "" {
				actualGroup = store.NormalizeMemberGroup(meta.RouteGroup)
			}

		}
		if routeID == 0 {
			if route, err := h.db.Route.GetByModel(req.Model); err == nil && route != nil {
				routeID = route.ID
			}
		}
		if err := h.db.RecordRouteRequest(store.RouteRequestOutcome{RequestID: req.RequestID,
			RouteID: routeID, MemberID: memberID, ChannelID: channelID, Model: req.Model,
			UpstreamModel: upstream, GroupName: actualGroup, Path: req.OpenAIPath, Outcome: outcome, Status: tracked.status}); err != nil {
			log.Printf("availability: final request: %v", err)
		}
		// usage_records only stores the HTTP status, so a delivery that got 200
		// and then broke mid-stream used to count as a success in the usage
		// summary and never showed up in the failed series, while the logs page
		// already labels it failed. Mirror the final outcome onto the metered
		// row so both views share one definition of "failed". Successful rows
		// keep the default empty value and pay no extra write.
		if outcome == "failed" {
			if _, err := h.db.Exec(`UPDATE usage_records SET completion_outcome = 'failed' WHERE request_id = ? AND COALESCE(completion_outcome, '') <> 'failed'`, req.RequestID); err != nil {
				log.Printf("availability: usage outcome: %v", err)
			}
		}
		if meta != nil && meta.AttemptLogID > 0 {
			// total_ms is the full client-visible duration, while latency_ms
			// keeps its historical time-to-upstream-headers meaning for existing
			// charts. For a stream, forward only returns after peeking the first
			// upstream byte, so deliveryStart is already past that byte: anchor
			// the total on first_byte_ms. Anchoring on latency_ms instead dropped
			// the header-to-first-byte wait and could leave total_ms below
			// first_byte_ms, which also made the TPS denominator nonsense.
			firstByte := 0
			if result != nil && result.FirstByteMs > 0 {
				firstByte = result.FirstByteMs
			}
			base := firstByte
			if base == 0 && result != nil && result.LatencyMs > 0 {
				base = result.LatencyMs
			}
			attemptMs := base + int(time.Since(deliveryStart).Milliseconds())
			// The client also waited for every earlier attempt that failed over
			// (a 125s 524 or a 180s transport timeout). total_ms is the full
			// client-visible duration, so include that wait: otherwise a 207s
			// request that failed over read as 27s and p95 charts hid the whole
			// penalty. Throughput stays anchored on attemptMs below because
			// waiting on failed candidates generated no tokens.
			totalMs := attemptMs
			if meta != nil && meta.PriorElapsedMs > 0 {
				totalMs += meta.PriorElapsedMs
			}
			// The usage backfill runs in onUsage, before first_byte_ms is stored,
			// so it can only divide by latency_ms (the header wait). Recompute
			// tokens_per_second here, once the real total and first-byte times are
			// both known. The effective window is the generation span (total minus
			// first byte) only when the stream was actually incremental; when the
			// first byte lands past the halfway point the upstream clearly returned
			// the answer in one burst, and a 10ms "generation window" reported
			// 77k tok/s for a 5s request. In that case fall back to end-to-end
			// throughput (completion over total).
			// Only a completed answer is a throughput sample: a stream the client
			// aborted or that broke mid-flight should not leave a throughput figure
			// at all.
			generationAnchor := firstByte
			generationWindow := 0
			if outcome == "ok" {
				if gen := attemptMs - generationAnchor; gen > 0 && gen*2 >= attemptMs {
					generationWindow = gen
				} else {
					generationWindow = attemptMs
				}
			}
			// A pre-header client cancel is currently recorded on the attempt row
			// as an upstream 502 ("cancelled"), which makes aborted downloads look
			// like upstream faults in status charts. Once the delivery resolves as
			// canceled, rewrite those rows to 499 (Client Closed Request) and mark
			// the brief as client_canceled. Mid-stream cancels keep their 200.
			streamAnomaly := result != nil && result.StreamAnomaly
			// A 2xx stream that failed after bytes already went out used to keep an
			// empty error_brief: the logs page showed "200 / failed" with no reason,
			// TopFailBriefs (which only lists rows with status >= 400 or a non-empty
			// brief) skipped them, and the channel diagnostics never counted the
			// worst case — truncation after the client already had partial text.
			// Label the two post-first-byte failures so they are explainable and
			// countable: an upstream protocol error frame, or a stream that ended
			// without any terminal signal (the client got an appended
			// stream_interrupted frame).
			streamFailureBrief := ""
			if outcome == "failed" && tracked.status >= 200 && tracked.status < 300 && tracked.sniffSSE && !streamAnomaly {
				if failedEvent {
					streamFailureBrief = "stream_error_frame"
				} else if !terminal {
					streamFailureBrief = "stream_interrupted"
				} else {
					// Terminal event was seen but the attempt still resolved as
					// failed (result.Err was set after the last chunk, e.g. a
					// post-stream adapter step). Without this branch those rows
					// stayed as "200 / failed" with an empty brief, skipped by
					// TopFailBriefs and channel diagnostics.
					streamFailureBrief = "stream_delivery_error"
				}
			}
			// Fill the (usually empty) error_detail for those rows too, so the
			// expanded log row explains what happened instead of only naming the
			// brief. Existing detail (e.g. an upstream error message) wins.
			streamFailureDetail := ""
			switch streamFailureBrief {
			case "stream_interrupted":
				streamFailureDetail = "upstream stream ended without a terminal signal; the client received a stream_interrupted frame"
				// The copy loop knows why the body stopped (reset by peer, short
				// read, downstream write failure). Without it every mid-stream break
				// reads the same, and "was it the channel or the client?" cannot be
				// answered from the log after the fact.
				if result != nil {
					streamFailureDetail += detailSuffix(result.StreamErr)
				}
			case "stream_error_frame":
				streamFailureDetail = "upstream sent a protocol error frame after partial stream output"
			case "stream_delivery_error":
				streamFailureDetail = "stream reached its terminal event but the attempt carried an error after delivery"
				if result != nil {
					streamFailureDetail += detailSuffix(result.Err)
				}
			}
			_, err := h.db.Exec(`UPDATE proxy_logs
				SET completion_outcome = ?, total_ms = ?,
					first_byte_ms = MAX(COALESCE(first_byte_ms, 0), ?),
					tokens_per_second = CASE
						WHEN ? = 'ok' AND completion_tokens > 0 AND ? > 0
							THEN completion_tokens / MAX(? / 1000.0, 0.01)
						WHEN ? <> 'ok' THEN 0
						ELSE tokens_per_second END,
					error_brief = CASE WHEN ? = 'canceled' AND status >= 500 THEN 'client_canceled' WHEN ? THEN 'duplicate_reasoning_content' WHEN ? <> '' THEN ? ELSE error_brief END,
					error_detail = CASE WHEN ? <> '' AND COALESCE(error_detail, '') = '' THEN ? ELSE error_detail END,
					status = CASE WHEN ? = 'canceled' AND status >= 500 THEN 499 ELSE status END
				WHERE id = ?`, outcome, totalMs, generationAnchor, outcome, generationWindow, float64(generationWindow), outcome, outcome, streamAnomaly, streamFailureBrief, streamFailureBrief, streamFailureDetail, streamFailureDetail, outcome, meta.AttemptLogID)
			if err != nil {
				log.Printf("availability: attempt completion: %v", err)
			}
		}
	}()
	writeUpstreamResult(tracked, ctx, req.RequestID, result, stream, onUsage, onProgress, onStreamError, estimate...)
	// A streamed answer that ended without a terminal signal was cut off (a
	// clean EOF, a stalled read, a dropped upstream). Once bytes went out the
	// upstream can no longer be retried, but the client should not mistake the
	// partial text for a finished answer: append an in-stream error frame so
	// OpenAI-compatible SDKs raise. Client cancels (ctx done / write error) are
	// left alone — there is nobody to read the frame.
	if stream && tracked.status >= 200 && tracked.status < 300 && !tracked.sawTerminal.Load() && !tracked.sawFailure.Load() &&
		tracked.writeErr == nil && (ctx == nil || ctx.Err() == nil) &&
		(result == nil || !result.StreamAnomaly) {
		injectedInterrupted = true
		_, _ = tracked.Write(streamInterruptedFrame(req, req.RequestID))
	}
	return
}
