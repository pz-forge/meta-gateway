package store

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func TestSlimLegacyDecisionSnapshots(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	now := time.Now().UTC()
	fullChannel := `{"id":7,"name":"chan-7","base_url":"https://example.com","models_csv":"` + strings.Repeat("m,", 80) + `m","notes":"` + strings.Repeat("x", 2048) + `"}`
	legacyPayload := `{"model":"alias","routing_mode":"balanced","evaluated_at":"2026-12-01T00:00:00Z","hook_decisions":[{"hook":"x"}],"candidates":[` +
		`{"candidate":{"upstream_model":"up-a","member":{"id":11,"route_id":3,"channel_id":7,"priority":1,"weight":100},"channel":` + fullChannel + `},"eligible":true,"reasons":["ok"],"score":0.9},` +
		`{"candidate":{"upstream_model":"up-b","member":{"id":12,"route_id":3,"channel_id":7,"priority":2},"channel":` + fullChannel + `},"eligible":false,"reasons":[],"score":0}` +
		`]}`
	// Production legacy rows predate compression, so insert the plain JSON
	// exactly as the old writer stored it.
	if _, err := db.Exec(`INSERT INTO decision_snapshots(request_id, model, route_id, selected_channel_id, attempt, payload, created_at) VALUES('req-legacy', 'alias', 3, 7, 1, ?, ?)`,
		legacyPayload, now.Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	slimPayload := []byte(`{"model":"alias","candidates":[{"candidate":{"upstream_model":"up-a","member_id":11,"channel":{"id":7,"name":"chan-7"}},"eligible":true,"reasons":["ok"],"score":0.9}]}`)
	if err := db.InsertDecisionSnapshot("req-slim", "alias", 3, 7, 1, slimPayload, now); err != nil {
		t.Fatal(err)
	}

	n, err := db.SlimLegacyDecisionSnapshots()
	if err != nil || n != 1 {
		t.Fatalf("slim = %d, %v; want 1, nil", n, err)
	}

	snap, err := db.LatestDecisionSnapshot("req-legacy")
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(snap.Payload, []byte("base_url")) || bytes.Contains(snap.Payload, []byte(`"member":`)) {
		t.Fatalf("slim payload still carries legacy detail: %s", snap.Payload)
	}
	var doc struct {
		Model         string            `json:"model"`
		RoutingMode   string            `json:"routing_mode"`
		HookDecisions []json.RawMessage `json:"hook_decisions"`
		Candidates    []struct {
			Candidate struct {
				UpstreamModel string          `json:"upstream_model"`
				MemberID      int64           `json:"member_id"`
				Member        json.RawMessage `json:"member"`
				Channel       struct {
					ID   int64  `json:"id"`
					Name string `json:"name"`
				} `json:"channel"`
			} `json:"candidate"`
			Eligible bool     `json:"eligible"`
			Reasons  []string `json:"reasons"`
			Score    float64  `json:"score"`
		} `json:"candidates"`
	}
	if err := json.Unmarshal(snap.Payload, &doc); err != nil {
		t.Fatalf("slim payload is not JSON: %v", err)
	}
	if doc.Model != "alias" || doc.RoutingMode != "balanced" || len(doc.HookDecisions) != 1 || len(doc.Candidates) != 2 {
		t.Fatalf("top-level fields lost: %+v", doc)
	}
	first := doc.Candidates[0]
	if first.Candidate.UpstreamModel != "up-a" || first.Candidate.MemberID != 11 || first.Candidate.Channel.ID != 7 || first.Candidate.Channel.Name != "chan-7" {
		t.Fatalf("first candidate = %+v", first.Candidate)
	}
	if len(first.Candidate.Member) != 0 || !first.Eligible || len(first.Reasons) != 1 || first.Reasons[0] != "ok" || first.Score != 0.9 {
		t.Fatalf("first evaluation = %+v", first)
	}
	second := doc.Candidates[1]
	if second.Candidate.UpstreamModel != "up-b" || second.Candidate.MemberID != 12 || second.Eligible || second.Candidate.Channel.Name != "chan-7" {
		t.Fatalf("second evaluation = %+v", second)
	}

	// Both rows are now marked slim: the rewritten legacy row and the
	// already-compact row inserted above.
	var pending int
	if err := db.QueryRow(`SELECT COUNT(*) FROM decision_snapshots WHERE slim = 0`).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending != 0 {
		t.Fatalf("pending legacy snapshots = %d, want 0", pending)
	}

	// Already-slim row stayed byte-identical, and a second pass is a no-op.
	n, err = db.SlimLegacyDecisionSnapshots()
	if err != nil || n != 0 {
		t.Fatalf("second slim = %d, %v; want 0, nil", n, err)
	}
	slimSnap, err := db.LatestDecisionSnapshot("req-slim")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bytes.TrimSpace(slimSnap.Payload), slimPayload) {
		t.Fatalf("slim row rewritten: %s", slimSnap.Payload)
	}
}

func TestIgnoreFlappingModelChanges(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	channelID, err := db.Channel.Create(&domain.Channel{Name: "flap-channel", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	insert := func(model, kind, status string, flap int) int64 {
		t.Helper()
		res, err := db.Exec(`INSERT INTO model_changes(channel_id, model_name, kind, status, detected_at, candidates_json, flap_count, partial_keys) VALUES(?, ?, ?, ?, ?, '[]', ?, 0)`,
			channelID, model, kind, status, now, flap)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := res.LastInsertId()
		return id
	}
	flappy := insert("flap-two", "removed", "pending", 2)
	mild := insert("flap-one", "removed", "pending", 1)
	added := insert("added-flap", "added", "pending", 5)
	done := insert("already-done", "removed", "resolved", 3)

	// Added rows carry flap_count since v4.158.0, so the sweep must clear the
	// flapping addition as well (it used to look at removals only).
	n, err := db.IgnoreFlappingModelChanges()
	if err != nil || n != 2 {
		t.Fatalf("ignore = %d, %v; want 2, nil", n, err)
	}
	statusOf := func(id int64) string {
		t.Helper()
		var status string
		if err := db.QueryRow(`SELECT status FROM model_changes WHERE id = ?`, id).Scan(&status); err != nil {
			t.Fatal(err)
		}
		return status
	}
	if got := statusOf(flappy); got != "ignored" {
		t.Fatalf("flapping pending status = %q, want ignored", got)
	}
	if statusOf(mild) != "pending" || statusOf(added) != "ignored" || statusOf(done) != "resolved" {
		t.Fatalf("unexpected row statuses: mild=%s added=%s done=%s", statusOf(mild), statusOf(added), statusOf(done))
	}
	if n, err := db.IgnoreFlappingModelChanges(); err != nil || n != 0 {
		t.Fatalf("second ignore = %d, %v; want 0, nil", n, err)
	}
}

func TestMigration160ModelChangeAlertRepeat(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	now := time.Now().UTC().Format(time.RFC3339Nano)
	insertRule := func(name, metric string, repeat int) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO alert_rules(name, metric, operator, threshold, repeat_after_seconds, created_at, updated_at) VALUES(?, ?, 'gt', 1, ?, ?, ?)`,
			name, metric, repeat, now, now); err != nil {
			t.Fatal(err)
		}
	}
	insertRule("removed-default", "model_change_removed", 0)
	insertRule("routes-default", "model_change_affected_routes", 0)
	insertRule("removed-custom", "model_change_removed", 3600)
	insertRule("fail-rate", "request_fail_rate", 0)

	sqlText, err := migrationFS.ReadFile("160_model_change_alert_repeat.sql")
	if err != nil {
		t.Fatalf("read migration: %v", err)
	}
	if _, err := db.Exec(string(sqlText)); err != nil {
		t.Fatalf("exec migration: %v", err)
	}
	repeatOf := func(name string) int {
		t.Helper()
		var repeat int
		if err := db.QueryRow(`SELECT repeat_after_seconds FROM alert_rules WHERE name = ?`, name).Scan(&repeat); err != nil {
			t.Fatal(err)
		}
		return repeat
	}
	if got := repeatOf("removed-default"); got != 86400 {
		t.Fatalf("model_change_removed repeat = %d, want 86400", got)
	}
	if got := repeatOf("routes-default"); got != 86400 {
		t.Fatalf("model_change_affected_routes repeat = %d, want 86400", got)
	}
	if got := repeatOf("removed-custom"); got != 3600 {
		t.Fatalf("explicit repeat overwritten: %d", got)
	}
	if got := repeatOf("fail-rate"); got != 0 {
		t.Fatalf("other metric repeat changed: %d", got)
	}
}

func TestPruneProxyLogs(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	oldID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "prune-old-unique", Model: "prune-model", Status: 200})
	if err != nil {
		t.Fatal(err)
	}
	newID, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "prune-new-unique", Model: "prune-model", Status: 200})
	if err != nil {
		t.Fatal(err)
	}
	oldStamp := sqliteUTC(time.Now().UTC().AddDate(0, 0, -120))
	if _, err := db.Exec(`UPDATE proxy_logs SET created_at = ? WHERE id = ?`, oldStamp, oldID); err != nil {
		t.Fatal(err)
	}
	oldBody, err := db.ProxyLog.InsertBody(&ProxyLogBody{LogID: oldID, RequestID: "prune-old-unique", RequestBody: "old", ResponseBody: "old"})
	if err != nil {
		t.Fatal(err)
	}
	newBody, err := db.ProxyLog.InsertBody(&ProxyLogBody{LogID: newID, RequestID: "prune-new-unique", RequestBody: "new", ResponseBody: "new"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE proxy_log_bodies SET created_at = ? WHERE id = ?`, oldStamp, oldBody); err != nil {
		t.Fatal(err)
	}

	// Boot the FTS index and confirm the old row is searchable before pruning;
	// the DELETE trigger must remove it from the index too.
	hits, err := db.ProxyLog.ListFilter(ProxyLogFilter{Query: "prune-old-unique", Limit: 10})
	if err != nil || len(hits) != 1 {
		t.Fatalf("pre-prune search hits=%d err=%v", len(hits), err)
	}
	ftsBefore := -1
	if err := db.QueryRow(`SELECT COUNT(*) FROM proxy_logs_fts`).Scan(&ftsBefore); err != nil {
		ftsBefore = -1
	}

	deleted, err := db.PruneProxyLogs(90)
	if err != nil || deleted != 1 {
		t.Fatalf("prune = %d, %v; want 1, nil", deleted, err)
	}
	var oldLogs, newLogs, oldBodies, newBodies int
	if err := db.QueryRow(`SELECT COUNT(*) FROM proxy_logs WHERE id = ?`, oldID).Scan(&oldLogs); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM proxy_logs WHERE id = ?`, newID).Scan(&newLogs); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM proxy_log_bodies WHERE id = ?`, oldBody).Scan(&oldBodies); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM proxy_log_bodies WHERE id = ?`, newBody).Scan(&newBodies); err != nil {
		t.Fatal(err)
	}
	if oldLogs != 0 || newLogs != 1 || oldBodies != 0 || newBodies != 1 {
		t.Fatalf("after prune logs old=%d new=%d bodies old=%d new=%d", oldLogs, newLogs, oldBodies, newBodies)
	}
	hits, err = db.ProxyLog.ListFilter(ProxyLogFilter{Query: "prune-old-unique", Limit: 10})
	if err != nil || len(hits) != 0 {
		t.Fatalf("post-prune search still sees old log: hits=%d err=%v", len(hits), err)
	}
	hits, err = db.ProxyLog.ListFilter(ProxyLogFilter{Query: "prune-new-unique", Limit: 10})
	if err != nil || len(hits) != 1 {
		t.Fatalf("post-prune search lost new log: hits=%d err=%v", len(hits), err)
	}
	if ftsBefore >= 0 {
		var ftsAfter int
		if err := db.QueryRow(`SELECT COUNT(*) FROM proxy_logs_fts`).Scan(&ftsAfter); err != nil {
			t.Fatal(err)
		}
		if ftsAfter != ftsBefore-1 {
			t.Fatalf("fts rows before=%d after=%d, want one fewer", ftsBefore, ftsAfter)
		}
	}

	// Disabled retention is a no-op and a second pass deletes nothing.
	if _, err := db.Exec(`UPDATE proxy_logs SET created_at = ? WHERE id = ?`, oldStamp, newID); err != nil {
		t.Fatal(err)
	}
	if n, err := db.PruneProxyLogs(0); err != nil || n != 0 {
		t.Fatalf("disabled prune = %d, %v", n, err)
	}
	var stillThere int
	if err := db.QueryRow(`SELECT COUNT(*) FROM proxy_logs WHERE id = ?`, newID).Scan(&stillThere); err != nil {
		t.Fatal(err)
	}
	if stillThere != 1 {
		t.Fatalf("disabled prune removed row")
	}
}
