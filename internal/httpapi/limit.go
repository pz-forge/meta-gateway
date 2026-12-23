package httpapi

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// Paging bounds shared by the admin list endpoints. Most handlers (proxy-logs,
// audit events, usage, backups, checkins, jobs) already enforce 1..500; the
// three that were added later — sessions, alert events and keepalive events —
// only rejected non-positive values, so a call like ?limit=99999999 returned
// every row. Measured on production: /admin/sessions 71KB in 0.43s instead of
// 1.8KB in 0.23s, /admin/alert-rules/events 139KB.
const (
	defaultAdminListLimit = 50
	maxAdminListLimit     = 500
)

// parseBoundedLimit parses an optional "limit" query value. An absent value
// keeps the caller's default; anything outside 1..max is a 400 instead of a
// silent unbounded scan. It writes the error response itself and reports false
// so callers can simply return.
func parseBoundedLimit(w http.ResponseWriter, raw string, def, max int) (int, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return def, true
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > max {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("limit must be between 1 and %d", max))
		return 0, false
	}
	return n, true
}
