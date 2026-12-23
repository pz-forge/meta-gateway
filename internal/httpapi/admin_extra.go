package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/lan/meta-gateway/internal/proxy"
	"github.com/lan/meta-gateway/internal/relay"
	"github.com/lan/meta-gateway/internal/store"
)

// ReplayProxy is the subset of the relay service used to re-send a captured
// request for diagnostic purposes.
type ReplayProxy interface {
	ForwardWithMeta(ctx context.Context, req proxy.Request) (*relay.Result, *proxy.AttemptMeta)
}

// RateLimitSource exposes the last observed upstream rate-limit snapshots.
type RateLimitSource interface {
	RateLimitSnapshots() []proxy.RateLimitSnapshot
}

// MemberHealthClearer drops the relay's in-memory failure streaks and
// model-scoped cooldowns for a route member. Clearing only the DB rows left
// those streaks alive, so the next failure resumed the old penalty and the
// "clear health" action looked like a no-op.
type MemberHealthClearer interface {
	ClearMemberRuntime(memberID, channelID int64, accountError bool)
}

// ModelCooldownSource lists the relay's active model-scoped cooldowns.
type ModelCooldownSource interface {
	ModelCooldowns() []proxy.ModelCooldownSnapshot
}

// SetModelCooldownSource wires the model cooldown source for the admin API.
func (h *AdminHandler) SetModelCooldownSource(src ModelCooldownSource) { h.modelCooldownSource = src }

// ModelCooldownClearer releases one member×model cooldown and its failure
// streak, e.g. right after an operator fixes the upstream model mapping.
type ModelCooldownClearer interface {
	ClearModelCooldown(memberID int64, model string) bool
}

// SetModelCooldownClearer wires the model cooldown clearer for the admin API.
func (h *AdminHandler) SetModelCooldownClearer(c ModelCooldownClearer) { h.modelCooldownClearer = c }

// SetReplayProxy wires the relay service for the admin replay endpoint.
func (h *AdminHandler) SetReplayProxy(p ReplayProxy) { h.replayProxy = p }

// SetRateLimitSource wires the observed rate-limit source for the admin API.
func (h *AdminHandler) SetRateLimitSource(src RateLimitSource) { h.rateLimitSource = src }

// SetMemberHealthClearer wires the relay service so clearing a route member's
// health also resets its in-memory failure streaks.
func (h *AdminHandler) SetMemberHealthClearer(c MemberHealthClearer) { h.memberHealthClearer = c }

// getProxyLogBody returns the captured request/response bodies for one proxy
// log row (if capture was enabled for that request).
func (h *AdminHandler) getProxyLogBody(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(chi.URLParam(r, "id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid log id")
		return
	}
	body, err := h.db.ProxyLog.GetBodyByLogID(id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if body == nil {
		// Distinguish a log that never existed (or was pruned) from one whose
		// body simply was not captured.
		exists, err := h.db.ProxyLog.Exists(id)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err.Error())
			return
		}
		if !exists {
			writeError(w, http.StatusNotFound, "proxy log not found")
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"available": false, "log_id": id})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"available": true,
		"log_id":    id,
		"body":      body,
	})
}

// replayProxyLog re-sends the captured request body through current routing.
// It is marked diagnostic so it does not affect channel health, and it does
// not record billing usage.
func (h *AdminHandler) replayProxyLog(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(chi.URLParam(r, "id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid log id")
		return
	}
	if h.replayProxy == nil {
		writeError(w, http.StatusServiceUnavailable, "replay is not available")
		return
	}
	body, err := h.db.ProxyLog.GetBodyByLogID(id)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	if body == nil || strings.TrimSpace(body.RequestBody) == "" {
		writeError(w, http.StatusNotFound, "no captured request body for this log")
		return
	}
	reqBody := []byte(body.RequestBody)
	if body.RequestTruncated {
		writeError(w, http.StatusConflict, "captured request body was truncated and cannot be replayed safely")
		return
	}
	model := strings.TrimSpace(body.Model)
	if model == "" {
		var probe struct {
			Model string `json:"model"`
		}
		if json.Unmarshal(reqBody, &probe) == nil {
			model = strings.TrimSpace(probe.Model)
		}
	}
	openAIPath := strings.TrimSpace(body.Path)
	if openAIPath == "" {
		openAIPath = "/v1/chat/completions"
	}
	stream := body.Stream
	if !stream {
		var probe struct {
			Stream bool `json:"stream"`
		}
		if json.Unmarshal(reqBody, &probe) == nil {
			stream = probe.Stream
		}
	}
	proxyReq := proxy.Request{
		OpenAIPath: openAIPath,
		Method:     http.MethodPost,
		Body:       reqBody,
		Model:      model,
		Stream:     stream,
		Diagnostic: true,
	}
	result, meta := h.replayProxy.ForwardWithMeta(r.Context(), proxyReq)
	if result == nil {
		writeError(w, http.StatusBadGateway, "replay returned no result")
		return
	}
	respText := ""
	headers := map[string]string{}
	status := 0
	if result != nil {
		status = result.StatusCode
		if result.Header != nil {
			headers = replayResponseHeaders(result.Header)
		}
		if result.Body != nil {
			const maxReplayBody = 128 << 10
			raw, _ := io.ReadAll(io.LimitReader(result.Body, maxReplayBody))
			_ = result.Body.Close()
			respText = string(raw)
		}
	}
	payload := map[string]any{
		"status":       status,
		"headers":      headers,
		"body":         respText,
		"request_body": body.RequestBody,
		"model":        model,
		"path":         openAIPath,
	}
	if meta != nil {
		payload["channel_id"] = meta.ChannelID
		payload["channel_name"] = meta.ChannelName
		payload["upstream_model"] = meta.UpstreamModel
	}
	if result.Err != nil {
		payload["error"] = result.Err.Error()
		if status == 0 {
			payload["status"] = http.StatusBadGateway
		}
	}
	writeJSON(w, http.StatusOK, payload)
}

// listSessions returns session/thread-level usage rollups.
func (h *AdminHandler) listSessions(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	since, until, ok := parseTimeRange(w, query)
	if !ok {
		return
	}
	limit, ok := parseBoundedLimit(w, query.Get("limit"), defaultAdminListLimit, maxAdminListLimit)
	if !ok {
		return
	}
	offset := 0
	if raw := strings.TrimSpace(query.Get("offset")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "offset must be a non-negative integer")
			return
		}
		offset = n
	}
	items, total, err := h.db.ProxyLog.ListSessions(store.SessionFilter{
		Since:  since,
		Until:  until,
		Query:  strings.TrimSpace(query.Get("q")),
		Limit:  limit,
		Offset: offset,
	})
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items":  items,
		"total":  total,
		"limit":  limit,
		"offset": offset,
	})
}

// listRateLimits returns the last observed upstream rate-limit headers per
// channel/model (observation only; the relay does not throttle from these).
func (h *AdminHandler) listRateLimits(w http.ResponseWriter, r *http.Request) {
	items := []proxy.RateLimitSnapshot{}
	if h.rateLimitSource != nil {
		items = h.rateLimitSource.RateLimitSnapshots()
	}
	if channelID := strings.TrimSpace(r.URL.Query().Get("channel_id")); channelID != "" {
		id, err := strconv.ParseInt(channelID, 10, 64)
		if err != nil || id <= 0 {
			writeError(w, http.StatusBadRequest, "channel_id must be a positive integer")
			return
		}
		filtered := items[:0]
		for _, item := range items {
			if item.ChannelID == id {
				filtered = append(filtered, item)
			}
		}
		items = filtered
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items})
}

// listModelCooldowns returns the relay's active model-scoped cooldowns
// (member×model parking after an upstream "no available channel" style failure).
// Without it that parking was visible only in relay logs, so the console showed
// a healthy member while requests kept skipping it for one model.
// modelCooldownItem adds the owning channel to a cooldown snapshot so an
// operator can act on it straight away instead of looking up member_id.
type modelCooldownItem struct {
	proxy.ModelCooldownSnapshot
	ChannelID   int64  `json:"channel_id"`
	ChannelName string `json:"channel_name"`
}

func (h *AdminHandler) listModelCooldowns(w http.ResponseWriter, r *http.Request) {
	items := []proxy.ModelCooldownSnapshot{}
	if h.modelCooldownSource != nil {
		items = h.modelCooldownSource.ModelCooldowns()
	}
	if raw := strings.TrimSpace(r.URL.Query().Get("member_id")); raw != "" {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || id <= 0 {
			writeError(w, http.StatusBadRequest, "member_id must be a positive integer")
			return
		}
		filtered := make([]proxy.ModelCooldownSnapshot, 0, len(items))
		for _, item := range items {
			if item.MemberID == id {
				filtered = append(filtered, item)
			}
		}
		items = filtered
	}
	if model := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("model"))); model != "" {
		filtered := make([]proxy.ModelCooldownSnapshot, 0, len(items))
		for _, item := range items {
			if item.Model == model {
				filtered = append(filtered, item)
			}
		}
		items = filtered
	}
	names := make(map[int64]string)
	if h.db != nil {
		if channels, err := h.db.Channel.List(); err == nil {
			for _, channel := range channels {
				names[channel.ID] = channel.Name
			}
		}
	}
	out := make([]modelCooldownItem, 0, len(items))
	for _, item := range items {
		view := modelCooldownItem{ModelCooldownSnapshot: item}
		if h.db != nil {
			if member, err := h.db.RouteMember.GetByID(item.MemberID); err == nil && member != nil {
				view.ChannelID = member.ChannelID
				view.ChannelName = names[member.ChannelID]
			}
		}
		out = append(out, view)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": out})
}

// deleteModelCooldown releases one member×model cooldown and resets its
// failure streak. Query params: member_id (positive int), model (required).
func (h *AdminHandler) deleteModelCooldown(w http.ResponseWriter, r *http.Request) {
	memberID, err := strconv.ParseInt(strings.TrimSpace(r.URL.Query().Get("member_id")), 10, 64)
	if err != nil || memberID <= 0 {
		writeError(w, http.StatusBadRequest, "member_id must be a positive integer")
		return
	}
	model := strings.TrimSpace(r.URL.Query().Get("model"))
	if model == "" {
		writeError(w, http.StatusBadRequest, "model is required")
		return
	}
	cleared := false
	if h.modelCooldownClearer != nil {
		cleared = h.modelCooldownClearer.ClearModelCooldown(memberID, model)
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "cleared": cleared})
}

// replayResponseHeaders picks the upstream headers an admin replay shows,
// applying the same sanitisation as the relay path (request id and Retry-After).
func replayResponseHeaders(src http.Header) map[string]string {
	headers := map[string]string{}
	for _, k := range []string{"Content-Type", "X-Request-Id", "X-Meta-Channel", "Retry-After"} {
		v := src.Get(k)
		if v == "" {
			continue
		}
		switch k {
		case "X-Request-Id":
			if v = proxy.SanitizeUpstreamRequestID(v); v == "" {
				continue
			}
		case "Retry-After":
			if v = upstreamRetryAfter(v); v == "" {
				continue
			}
		}
		headers[k] = v
	}
	return headers
}
