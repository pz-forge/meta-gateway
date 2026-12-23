package httpapi

import (
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/lan/meta-gateway/internal/store"
)

func writeModelChangeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrModelChangeInvalid):
		writeError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, store.ErrModelChangeConflict):
		writeError(w, http.StatusConflict, err.Error())
	default:
		writeStoreError(w, err)
	}
}
func (h *AdminHandler) listModelChanges(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	status := strings.ToLower(strings.TrimSpace(query.Get("status")))
	switch status {
	case "", "all":
	case "pending", "resolved", "ignored", "applied":
	default:
		writeError(w, http.StatusBadRequest, "status must be one of pending, resolved, ignored, applied")
		return
	}
	kind := strings.ToLower(strings.TrimSpace(query.Get("kind")))
	switch kind {
	case "", "all":
	case "added", "removed":
	default:
		writeError(w, http.StatusBadRequest, "kind must be added or removed")
		return
	}
	limit := 0
	if raw := strings.TrimSpace(query.Get("limit")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > 5000 {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and 5000")
			return
		}
		limit = v
	}
	result, err := h.db.ModelChanges()
	if err != nil {
		writeModelChangeError(w, err)
		return
	}
	// Optional narrowing for scripts and dashboards: status, kind and limit
	// (newest N, items are ordered id DESC). Without params the full list is
	// returned exactly as before. Summary keeps describing the whole set so a
	// filtered view still shows global counters.
	if status != "" && status != "all" || kind != "" && kind != "all" || limit > 0 {
		items := make([]store.ModelChange, 0, len(result.Items))
		for _, item := range result.Items {
			if status != "" && status != "all" && item.Status != status {
				continue
			}
			if kind != "" && kind != "all" && item.Kind != kind {
				continue
			}
			items = append(items, item)
			if limit > 0 && len(items) >= limit {
				break
			}
		}
		result.Items = items
	}
	writeJSON(w, http.StatusOK, result)
}
func (h *AdminHandler) ignoreModelChanges(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDs []int64 `json:"ids"`
	}
	if err := decodeJSON(w, r, &req, 0, false); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	if err := h.db.IgnoreModelChanges(req.IDs); err != nil {
		writeModelChangeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]int{"updated": len(req.IDs)})
}
func (h *AdminHandler) previewModelChanges(w http.ResponseWriter, r *http.Request) {
	var req store.ModelChangeRequest
	if err := decodeJSON(w, r, &req, 0, false); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	result, err := h.db.PreviewModelChanges(req)
	if err != nil {
		writeModelChangeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
func (h *AdminHandler) applyModelChanges(w http.ResponseWriter, r *http.Request) {
	var req store.ModelChangeRequest
	if err := decodeJSON(w, r, &req, 0, false); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	updated, err := h.db.ApplyModelChanges(req)
	if err != nil {
		writeModelChangeError(w, err)
		return
	}
	h.invalidateRoutingCaches()
	writeJSON(w, http.StatusOK, map[string]int{"updated": updated})
}

// Discarding is the other half of handling a removal: instead of repointing the
// member, the operator deletes the dead binding (and the route with it when it
// had no other member).
func (h *AdminHandler) previewModelDiscard(w http.ResponseWriter, r *http.Request) {
	var req store.ModelChangeDiscardRequest
	if err := decodeJSON(w, r, &req, 0, false); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	result, err := h.db.PreviewModelDiscard(req)
	if err != nil {
		writeModelChangeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (h *AdminHandler) applyModelDiscard(w http.ResponseWriter, r *http.Request) {
	var req store.ModelChangeDiscardRequest
	if err := decodeJSON(w, r, &req, 0, false); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}
	result, err := h.db.ApplyModelDiscard(req)
	if err != nil {
		writeModelChangeError(w, err)
		return
	}
	h.invalidateRoutingCaches()
	writeJSON(w, http.StatusOK, result)
}
