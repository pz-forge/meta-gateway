package httpapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/lan/meta-gateway/internal/store"
)

type channelDiagnosticsTotals struct {
	Requests            int64 `json:"requests"`
	Errors              int64 `json:"errors"`
	RateLimited         int64 `json:"rate_limited"`
	HeaderTimeouts      int64 `json:"header_timeouts"`
	FirstByteTimeouts   int64 `json:"first_byte_timeouts"`
	StreamInterruptions int64 `json:"stream_interruptions"`
	EmptyResponses      int64 `json:"empty_responses"`
}

type channelDiagnosticsResponse struct {
	ChannelID int64                           `json:"channel_id"`
	Days      int                             `json:"days"`
	Models    []store.ChannelModelDiagnostics `json:"models"`
	Totals    channelDiagnosticsTotals        `json:"totals"`
}

func (h *AdminHandler) channelDiagnostics(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(strings.TrimSpace(chi.URLParam(r, "id")), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, 400, "invalid channel id")
		return
	}
	days := 7
	if raw := strings.TrimSpace(r.URL.Query().Get("days")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			days = v
		}
	}
	if days > 90 {
		days = 90
	}
	channel, err := h.db.Channel.GetByID(id)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if channel == nil {
		writeError(w, http.StatusNotFound, "channel not found")
		return
	}
	models, err := h.db.ChannelModelDiagnostics(id, days)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if models == nil {
		models = []store.ChannelModelDiagnostics{}
	}
	resp := channelDiagnosticsResponse{ChannelID: id, Days: days, Models: models}
	for _, m := range models {
		resp.Totals.Requests += m.Requests
		resp.Totals.Errors += m.Errors
		resp.Totals.RateLimited += m.RateLimited
		resp.Totals.HeaderTimeouts += m.HeaderTimeouts
		resp.Totals.FirstByteTimeouts += m.FirstByteTimeouts
		resp.Totals.StreamInterruptions += m.StreamInterruptions
		resp.Totals.EmptyResponses += m.EmptyResponses
	}
	writeJSON(w, 200, resp)
}
