package httpapi

import (
	"net/http"
	"strconv"
	"strings"

	"github.com/lan/meta-gateway/internal/store"
)

type usageBillingSummaryResponse struct {
	Days int                            `json:"days"`
	Rows []store.UsageBillingSummaryRow `json:"rows"`
}

// usageBillingSummary aggregates usage_records by billing status for the
// recent window so the console can show pricing coverage.
func (h *AdminHandler) usageBillingSummary(w http.ResponseWriter, r *http.Request) {
	days := 7
	if raw := strings.TrimSpace(r.URL.Query().Get("days")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			days = v
		}
	}
	if days > 365 {
		days = 365
	}
	rows, err := h.db.UsageBillingSummary(days)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	if rows == nil {
		rows = []store.UsageBillingSummaryRow{}
	}
	writeJSON(w, 200, usageBillingSummaryResponse{Days: days, Rows: rows})
}

// backfillUsageEstimates estimates historical unpriced usage rows from catalog
// reference quotes. It is manual, idempotent, and only changes usage_records
// cost/billing_status/billing_evidence; downstream quota usage is untouched.
func (h *AdminHandler) backfillUsageEstimates(w http.ResponseWriter, r *http.Request) {
	days := 90
	if raw := strings.TrimSpace(r.URL.Query().Get("days")); raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v > 0 {
			days = v
		}
	}
	if days > 365 {
		days = 365
	}
	res, err := h.db.BackfillCatalogEstimates(days)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, 200, res)
}
