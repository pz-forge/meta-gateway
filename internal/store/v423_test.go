package store

import (
	"testing"
	"time"
)

func TestPruneModelBlocksExpiresOldBlocks(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	if err := db.BlockModel(3, "old-model", "upstream_status_404"); err != nil {
		t.Fatal(err)
	}
	if err := db.BlockModel(3, "new-model", "upstream_status_404"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE channel_model_blocks SET created_at = ? WHERE model = ?`,
		now.Add(-8*24*time.Hour).Format(time.RFC3339Nano), "old-model"); err != nil {
		t.Fatal(err)
	}
	deleted, err := db.PruneModelBlocks(now.Add(-7 * 24 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Fatalf("pruned = %d, want 1", deleted)
	}
	if blocked, err := db.IsModelBlocked(3, "old-model"); err != nil || blocked {
		t.Fatalf("old-model still blocked=%v err=%v", blocked, err)
	}
	if blocked, err := db.IsModelBlocked(3, "new-model"); err != nil || !blocked {
		t.Fatalf("new-model blocked=%v err=%v, want true", blocked, err)
	}
}

func TestPruneProbeHistoryKeepsRunningTasksAndFreshRows(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	old := now.Add(-40 * 24 * time.Hour).Format("2006-01-02 15:04:05")
	fresh := now.Format("2006-01-02 15:04:05")
	exec := func(q string, args ...any) int64 {
		t.Helper()
		res, err := db.Exec(q, args...)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		id, _ := res.LastInsertId()
		return id
	}
	oldTask := exec(`INSERT INTO probe_tasks (status, total, max_tokens, concurrency, started_at) VALUES ('done', 1, 16, 1, ?)`, old)
	_ = exec(`INSERT INTO probe_tasks (status, total, max_tokens, concurrency, started_at) VALUES ('running', 1, 16, 1, ?)`, old)
	_ = exec(`INSERT INTO probe_tasks (status, total, max_tokens, concurrency, started_at) VALUES ('done', 1, 16, 1, ?)`, fresh)
	exec(`INSERT INTO probe_results (task_id, channel_id, model, ok, status_code, error, latency_ms, probed_at) VALUES (?, 1, 'm', 1, 200, '', 10, ?)`, oldTask, old)
	exec(`INSERT INTO probe_results (task_id, channel_id, model, ok, status_code, error, latency_ms, probed_at) VALUES (?, 1, 'm', 1, 200, '', 10, ?)`, oldTask, fresh)
	exec(`INSERT INTO model_health (channel_id, model, ok, latency_ms, probed_at, source) VALUES (1, 'old-model', 0, 10, ?, 'probe')`, old)
	exec(`INSERT INTO model_health (channel_id, model, ok, latency_ms, probed_at, source) VALUES (1, 'fresh-model', 1, 10, ?, 'probe')`, fresh)

	results, tasks, health, err := db.PruneProbeHistory(now.Add(-30 * 24 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if results != 1 || tasks != 1 || health != 1 {
		t.Fatalf("pruned results=%d tasks=%d health=%d, want 1/1/1", results, tasks, health)
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM probe_tasks`).Scan(&count); err != nil || count != 2 {
		t.Fatalf("remaining tasks=%d err=%v, want 2 (running + fresh)", count, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM probe_results`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("remaining results=%d err=%v, want 1", count, err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM model_health`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("remaining health=%d err=%v, want 1", count, err)
	}
}

func TestPruneUndoneUnifyBatchesKeepsActiveBatches(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	old := now.Add(-40 * 24 * time.Hour).Format("2006-01-02 15:04:05")
	fresh := now.Format("2006-01-02 15:04:05")
	insertBatch := func(undoneAt any) int64 {
		t.Helper()
		res, err := db.Exec(`INSERT INTO model_unify_batches (canonical, route_id, undone_at) VALUES ('c', 1, ?)`, undoneAt)
		if err != nil {
			t.Fatal(err)
		}
		id, _ := res.LastInsertId()
		if _, err := db.Exec(`INSERT INTO model_unify_ops (batch_id, seq, op, route_id) VALUES (?, 1, 'route_created', 1)`, id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	oldUndone := insertBatch(old)
	freshUndone := insertBatch(fresh)
	active := insertBatch(nil)

	batches, ops, err := db.PruneUndoneUnifyBatches(now.Add(-30 * 24 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if batches != 1 || ops != 1 {
		t.Fatalf("pruned batches=%d ops=%d, want 1/1", batches, ops)
	}
	remaining := func(id int64) bool {
		var n int
		if err := db.QueryRow(`SELECT COUNT(*) FROM model_unify_batches WHERE id = ?`, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	}
	if remaining(oldUndone) {
		t.Fatal("old undone batch survived")
	}
	if !remaining(freshUndone) || !remaining(active) {
		t.Fatal("fresh undone or active batch was pruned")
	}
	var opCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM model_unify_ops WHERE batch_id = ?`, oldUndone).Scan(&opCount); err != nil || opCount != 0 {
		t.Fatalf("old batch ops left = %d err=%v", opCount, err)
	}
}

func TestConsecutiveMemberProbeFailuresSkipsAntiProbeBlocks(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	insert := func(status int, errText string) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO probe_results (task_id, channel_id, member_id, model, upstream_model, ok, status_code, error, probed_at)
			VALUES (1, 1, 7, 'alias', 'real-model', 0, ?, ?, ?)`, status, errText, now.Format("2006-01-02 15:04:05")); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Second)
	}
	insert(500, "upstream error")
	insert(400, `{"code":"anti_probe_blocked","message":"反测活已拦截本次请求"}`)
	insert(500, "upstream error")
	if n, err := db.ConsecutiveMemberProbeFailures(7, "real-model"); err != nil || n != 2 {
		t.Fatalf("consecutive = %d, %v; want 2 (blocked row skipped)", n, err)
	}
	if _, err := db.Exec(`INSERT INTO probe_results (task_id, channel_id, member_id, model, upstream_model, ok, status_code, error, probed_at)
		VALUES (1, 1, 7, 'alias', 'real-model', 1, 200, '', ?)`, now.Format("2006-01-02 15:04:05")); err != nil {
		t.Fatal(err)
	}
	if n, err := db.ConsecutiveMemberProbeFailures(7, "real-model"); err != nil || n != 0 {
		t.Fatalf("after success consecutive = %d, %v; want 0", n, err)
	}
}

func TestModelHealthStale(t *testing.T) {
	if modelHealthStale("") {
		t.Fatal("empty timestamp reported stale")
	}
	if modelHealthStale(time.Now().UTC().Format("2006-01-02 15:04:05")) {
		t.Fatal("fresh timestamp reported stale")
	}
	if !modelHealthStale(time.Now().UTC().Add(-25 * time.Hour).Format("2006-01-02 15:04:05")) {
		t.Fatal("25h old timestamp not reported stale")
	}
}
