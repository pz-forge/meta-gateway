package store

import "testing"

// TestProxyLogFailedFilterIncludesFailedDeliveries: a 2xx response whose
// delivery failed (a stream cut off after bytes went out, or an upstream error
// frame) is recorded with status 200 and completion_outcome='failed'. The
// "failed only" filter must list it next to 4xx/5xx failures, while still
// hiding client errors (400/422), canceled and pending rows.
func TestProxyLogFailedFilterIncludesFailedDeliveries(t *testing.T) {
	db := openDiagTestDB(t)
	seed := func(req string, status int, outcome string) int64 {
		t.Helper()
		res, err := db.Exec(`INSERT INTO proxy_logs (request_id, channel_id, model, status, completion_outcome, created_at) VALUES (?, 77, 'm', ?, ?, datetime('now'))`, req, status, outcome)
		if err != nil {
			t.Fatal(err)
		}
		id, err := res.LastInsertId()
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	truncated := seed("r-trunc", 200, "failed")
	okRow := seed("r-ok", 200, "ok")
	client400 := seed("r-400", 400, "failed")
	client422 := seed("r-422", 422, "failed")
	upstream502 := seed("r-502", 502, "failed")
	canceled := seed("r-cancel", 499, "canceled")

	rows, err := db.ProxyLog.ListFilter(ProxyLogFilter{FailedOnly: true, Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	got := map[int64]bool{}
	for _, r := range rows {
		got[r.ID] = true
	}
	if !got[truncated] {
		t.Fatalf("failed filter missed the 200/failed (truncated stream) row %d", truncated)
	}
	if !got[upstream502] {
		t.Fatalf("failed filter missed the 502 row %d", upstream502)
	}
	for name, id := range map[string]int64{
		"ok":       okRow,
		"400":      client400,
		"422":      client422,
		"canceled": canceled,
	} {
		if got[id] {
			t.Fatalf("failed filter must not list the %s row %d", name, id)
		}
	}
}
