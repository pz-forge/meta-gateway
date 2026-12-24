package httpapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/lan/meta-gateway/internal/store"
)

// Channel output caps are the ceilings the gateway has learned about upstreams
// that silently cut answers short (HTTP 200 with finish_reason=length well below
// the requested budget). They steer routing away from the truncated channel for
// up to 24h. Until now the only way to inspect or forget one was to read/delete
// SQLite rows by hand over SSH; these endpoints make that a normal admin action.

// listChannelOutputCaps returns every learned ceiling, newest first.
func (h *AdminHandler) listChannelOutputCaps(w http.ResponseWriter, r *http.Request) {
	items, err := h.db.ChannelOutputCap.List()
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if items == nil {
		items = []store.ChannelOutputCap{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "count": len(items)})
}

// deleteChannelOutputCap forgets one (channel, model) ceiling so the next
// request retries that channel. Query params keep model names containing "/"
// intact, unlike a path segment.
func (h *AdminHandler) deleteChannelOutputCap(w http.ResponseWriter, r *http.Request) {
	channelID, err := strconv.ParseInt(strings.TrimSpace(r.URL.Query().Get("channel_id")), 10, 64)
	if err != nil || channelID <= 0 {
		writeError(w, http.StatusBadRequest, "channel_id required")
		return
	}
	model := strings.TrimSpace(r.URL.Query().Get("model"))
	if model == "" {
		writeError(w, http.StatusBadRequest, "model required")
		return
	}
	if err := h.db.ChannelOutputCap.Delete(channelID, model); err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "channel_id": channelID, "model": model})
}

// listOutputAcceptance returns the long-output acceptance verdicts written when
// a member joined the routing (or was re-checked). With ?pending=1 it lists the
// members still waiting for a check instead.
func (h *AdminHandler) listOutputAcceptance(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	if truthyQuery(q.Get("pending")) {
		limit, _ := strconv.Atoi(q.Get("limit"))
		if limit <= 0 {
			limit = 100
		}
		if limit > 500 {
			limit = 500
		}
		items, err := h.db.OutputAcceptance.Pending(limit)
		if err != nil {
			writeStoreError(w, err)
			return
		}
		if items == nil {
			items = []store.PendingAcceptanceMember{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"pending": items, "count": len(items)})
		return
	}
	// ?ok=0 (or false) narrows the list to failing verdicts and ?ok=1 to
	// passing ones; ?limit=N caps the rows. Both are optional so the old
	// full-list call keeps working. The console panel uses
	// ?ok=0&limit=20 instead of pulling every verdict (with 1k+ members that
	// is a ~280KB JSON payload refreshed every 30s).
	var okFilter *bool
	switch strings.ToLower(strings.TrimSpace(q.Get("ok"))) {
	case "":
	case "1", "true", "yes":
		want := true
		okFilter = &want
	case "0", "false", "no":
		want := false
		okFilter = &want
	default:
		writeError(w, http.StatusBadRequest, "ok must be 0 or 1")
		return
	}
	limit := 0
	if raw := strings.TrimSpace(q.Get("limit")); raw != "" {
		n, convErr := strconv.Atoi(raw)
		if convErr != nil || n < 0 {
			writeError(w, http.StatusBadRequest, "limit must be a non-negative integer")
			return
		}
		limit = n
		if limit > 500 {
			limit = 500
		}
	}
	total, failed, err := h.db.OutputAcceptance.Counts()
	if err != nil {
		writeStoreError(w, err)
		return
	}
	pending, err := h.db.OutputAcceptance.PendingCount()
	if err != nil {
		writeStoreError(w, err)
		return
	}
	items, err := h.db.OutputAcceptance.ListFiltered(okFilter, limit)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if items == nil {
		items = []store.MemberOutputAcceptance{}
	}
	// A bare "N queued" leaves the operator guessing which members are stuck,
	// so include the head of the queue (the ones the sweep will test first).
	pendingItems := []store.PendingAcceptanceMember{}
	if pending > 0 {
		sample := pending
		if sample > pendingPreviewLimit {
			sample = pendingPreviewLimit
		}
		if pendingItems, err = h.db.OutputAcceptance.Pending(sample); err != nil {
			writeStoreError(w, err)
			return
		}
		if pendingItems == nil {
			pendingItems = []store.PendingAcceptanceMember{}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"items": items, "count": total, "failed": failed, "pending": pending,
		"pending_items": pendingItems,
	})
}

// pendingPreviewLimit bounds the inline queue sample so a large backlog can
// never turn the 30s console poll back into a multi-hundred-KB payload.
const pendingPreviewLimit = 20

// deleteOutputAcceptance forgets one member's verdict so the background sweep
// re-checks it on its next pass. This is the on-demand equivalent of the manual
// SQL row delete an operator needed before.
func (h *AdminHandler) deleteOutputAcceptance(w http.ResponseWriter, r *http.Request) {
	memberID, err := strconv.ParseInt(strings.TrimSpace(r.URL.Query().Get("member_id")), 10, 64)
	if err != nil || memberID <= 0 {
		writeError(w, http.StatusBadRequest, "member_id required")
		return
	}
	if err := h.db.OutputAcceptance.Delete(memberID); err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "member_id": memberID})
}

// truthyQuery accepts the loose forms an operator might type.
func truthyQuery(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "1", "true", "yes", "on":
		return true
	}
	return false
}
