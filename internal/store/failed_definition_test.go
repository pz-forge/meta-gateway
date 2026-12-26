package store

import (
	"testing"
	"time"
)

// The fail-rate alert (FailRate + TopFailingChannels + TopFailBriefs) and the
// session error count used to look at "status >= 400 OR error_brief <> ”",
// while the logs page marks a request failed when status >= 400 or
// completion_outcome = 'failed'. A 2xx delivery that broke without a brief was
// therefore counted as failed on the logs page but missed by the alert and the
// session list. All of them now share failedDeliveryPredicate; this test pins
// that they agree on the same rows and keep the 400/422 + canceled exclusions.
func TestFailedDefinitionSharedByAlertsAndSessions(t *testing.T) {
	db := openDiagTestDB(t)
	seed := func(req string, channelID int, status int, outcome, brief string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO proxy_logs
			(request_id, channel_id, model, status, completion_outcome, error_brief, session_key, created_at)
			VALUES (?, ?, 'm', ?, ?, ?, 'sess-a', datetime('now'))`,
			req, channelID, status, outcome, brief); err != nil {
			t.Fatal(err)
		}
	}
	seed("ok", 77, 200, "ok", "")
	seed("trunc-nobrief", 77, 200, "failed", "")
	seed("frame", 77, 200, "failed", "stream_error_frame")
	seed("upstream-502", 78, 502, "failed", "")
	seed("client-400", 77, 400, "failed", "")
	seed("client-422", 77, 422, "failed", "")
	seed("canceled-499", 77, 499, "canceled", "")
	seed("canceled-200", 78, 200, "canceled", "")
	// A promoted failover row left behind by a channel deletion: the attempt
	// failed, but the request was delivered by the channel that no longer
	// exists. It counts as a request and must not appear as a failure anywhere.
	seed("delivered-elsewhere", 77, 429, deliveredElsewhereOutcome, "")

	since := time.Now().UTC().Add(-time.Hour)
	total, failed := db.ProxyLog.FailRate(since)
	// total drops canceled rows (499/200-canceled) and keeps the delivered row
	// => 7 rows; failed counts the empty-brief 200, the error frame and the 502,
	// but not 400/422 and not the delivered-elsewhere 429.
	if total != 7 || failed != 3 {
		t.Fatalf("FailRate = %d total / %d failed, want 7/3", total, failed)
	}

	channels, err := db.ProxyLog.TopFailingChannels(since, 5)
	if err != nil {
		t.Fatal(err)
	}
	byChannel := map[int64]int{}
	for _, st := range channels {
		byChannel[st.ChannelID] = st.Failed
	}
	if byChannel[77] != 2 || byChannel[78] != 1 {
		t.Fatalf("TopFailingChannels = %v, want channel 77:2 (empty-brief 200 + frame) and 78:1 (502)", byChannel)
	}

	briefs, err := db.ProxyLog.TopFailBriefs(since, 5)
	if err != nil {
		t.Fatal(err)
	}
	byBrief := map[string]int{}
	for _, st := range briefs {
		byBrief[st.Brief] = st.Count
	}
	if byBrief["HTTP 200"] != 1 || byBrief["stream_error_frame"] != 1 || byBrief["HTTP 502"] != 1 {
		t.Fatalf("TopFailBriefs = %v, want HTTP 200:1, stream_error_frame:1, HTTP 502:1", byBrief)
	}

	sessions, _, err := db.ProxyLog.ListSessions(SessionFilter{Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(sessions) != 1 || sessions[0].ErrorCount != 3 {
		t.Fatalf("session error_count = %+v, want 3 failed requests for sess-a", sessions)
	}
}
