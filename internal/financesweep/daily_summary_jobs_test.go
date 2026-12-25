package financesweep

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/webhook"
)

// captureDigest runs one digest against a throwaway webhook and returns the
// rendered message.
func captureDigest(t *testing.T, db *store.DB, now time.Time) string {
	t.Helper()
	var got struct {
		Message string `json:"message"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &got)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	summary := NewDailySummary(db, webhook.New(server.URL, 0), 24*time.Hour, true)
	summary.now = func() time.Time { return now }
	summary.runOnce(context.Background())
	return got.Message
}

// The scheduled jobs (backup, db_gc, discovery_refresh, alert sweep) report
// nowhere: no alert rule watches job_runs and the console's job history is a tab
// nobody reads daily. A backup failing every night stayed invisible until the
// night it was needed, so the digest — the one message read every day — has to
// name it.
func TestDailySummaryReportsFailedJobs(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		if err := db.RecordJobRun("backup", now.Add(-time.Duration(i+1)*time.Hour), time.Second, errors.New("disk full"), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.RecordJobRun("db_gc", now.Add(-time.Hour), time.Second, nil, nil); err != nil {
		t.Fatal(err)
	}
	// Outside the window: must not leak into the digest.
	if err := db.RecordJobRun("backup", now.Add(-72*time.Hour), time.Second, errors.New("ancient"), nil); err != nil {
		t.Fatal(err)
	}

	msg := captureDigest(t, db, now)
	if !strings.Contains(msg, "近24小时任务失败 2 次：backup ×2") {
		t.Fatalf("digest missing job failure line:\n%s", msg)
	}
}

// A clean day should say so — "nothing failed" and "nothing ran" look identical
// if the line is simply dropped, and a silently dead scheduler is exactly the
// failure mode this line exists to catch.
func TestDailySummaryReportsJobSuccessWhenClean(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		if err := db.RecordJobRun("db_gc", now.Add(-time.Duration(i+1)*time.Hour), time.Second, nil, nil); err != nil {
			t.Fatal(err)
		}
	}

	msg := captureDigest(t, db, now)
	if !strings.Contains(msg, "近24小时任务: 2 次全部成功") {
		t.Fatalf("digest missing job success line:\n%s", msg)
	}
	if strings.Contains(msg, "任务失败") {
		t.Fatalf("clean day must not mention failures:\n%s", msg)
	}
}

// Every deploy cancels in-flight jobs; counting those as failures is what made
// the job history untrustworthy before RecordJobRun learned the "canceled" status.
func TestDailySummaryIgnoresCanceledJobRuns(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	if err := db.RecordJobRun("db_gc", now.Add(-time.Hour), time.Second, nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordJobRun("discovery_refresh", now.Add(-time.Hour), time.Second, context.Canceled, nil); err != nil {
		t.Fatal(err)
	}

	msg := captureDigest(t, db, now)
	if strings.Contains(msg, "任务失败") {
		t.Fatalf("canceled run counted as a failure:\n%s", msg)
	}
	if !strings.Contains(msg, "近24小时任务: 1 次全部成功") {
		t.Fatalf("digest missing job success line:\n%s", msg)
	}
}

// health_sweep records a failed run whenever most probed channels are down —
// on production that is a routine event ("2 of 3 probes failed"), not a defect
// in the gateway's own schedule. Counting it would print "任务失败" right next to
// the same message's 不健康 channel count, blaming the wrong component. The
// channel problem already speaks through the health line and channel alerts.
func TestDailySummaryIgnoresHealthSweepFailures(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		if err := db.RecordJobRun("health_sweep", now.Add(-time.Duration(i+1)*time.Hour), time.Second, errors.New("2 of 3 probes failed"), nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := db.RecordJobRun("db_gc", now.Add(-time.Duration(i+1)*time.Hour), time.Second, nil, nil); err != nil {
			t.Fatal(err)
		}
	}

	msg := captureDigest(t, db, now)
	if strings.Contains(msg, "任务失败") {
		t.Fatalf("health_sweep probe failure reported as a job failure:\n%s", msg)
	}
	if !strings.Contains(msg, "近24小时任务: 2 次全部成功") {
		t.Fatalf("digest should count only the real job:\n%s", msg)
	}
	if strings.Contains(msg, "health_sweep") {
		t.Fatalf("skipped job name leaked into the digest:\n%s", msg)
	}
}

// With no job history at all (fresh install, or a window with no runs) the digest
// must stay quiet rather than print a bare "0 次".
func TestDailySummaryOmitsJobLineWithoutRuns(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	msg := captureDigest(t, db, time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC))
	if strings.Contains(msg, "近24小时任务") {
		t.Fatalf("unexpected job line without runs:\n%s", msg)
	}
}

// An api-key-only install never records a balance snapshot: the finance sweep can
// only query sites that store a user credential, and this deployment has none.
// The old fixed line "低余额: 见各连接详情页" therefore pointed at pages that were
// never populated — a permanently empty row, every single day.
func TestDailySummaryOmitsLowBalanceLineWithoutSnapshots(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	msg := captureDigest(t, db, time.Date(2026, 12, 25, 23, 45, 0, 0, time.UTC))
	if strings.Contains(msg, "低余额") || strings.Contains(msg, "余额最低") {
		t.Fatalf("digest should not print an empty balance row:\n%s", msg)
	}
}

// When snapshots do exist, the digest names the cheapest channels — the number an
// operator wants without opening one page per connection.
func TestDailySummaryNamesCheapestChannels(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 23, 45, 0, 0, time.UTC)
	seed := []struct {
		id      int64
		name    string
		balance int64
	}{
		{1, "灵境公益站", 4000},
		{2, "伏枥公益站", 120000},
		{3, "蚂蚁数科", 900000},
		{4, "一个名字特别特别长的公益中转站点集合测试", 7000},
	}
	for _, s := range seed {
		if err := db.InsertBalanceHistory(s.id, s.name, s.balance, now.Add(-2*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}

	msg := captureDigest(t, db, now)
	if !strings.Contains(msg, "余额最低:") {
		t.Fatalf("digest should name cheapest channels:\n%s", msg)
	}
	line := ""
	for _, l := range strings.Split(msg, "\n") {
		if strings.HasPrefix(l, "余额最低:") {
			line = l
			break
		}
	}
	// Cheapest three, in order: 灵境 0.4万, 某超长… 0.7万, 伏枥 12.0万.
	for _, want := range []string{"灵境公益站 0.4万", "…", "12.0万"} {
		if !strings.Contains(line, want) {
			t.Fatalf("balance line %q missing %q", line, want)
		}
	}
	if strings.Contains(line, "90.0万") {
		t.Fatalf("only the cheapest three should be listed: %q", line)
	}
}

// The "近24小时任务" line counts attempts, so a job that stopped being scheduled
// leaves it saying 全部成功 forever: no row, no failure, no complaint. This is
// the worst kind of silence — a backup that stopped three days ago still reads as
// healthy until the night it is needed. The digest has to say it out loud.
func TestDailySummaryReportsSilentJobs(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 23, 45, 0, 0, time.UTC)
	record := func(job string, at time.Time) {
		t.Helper()
		if err := db.RecordJobRun(job, at, time.Second, nil, nil); err != nil {
			t.Fatalf("record %s: %v", job, err)
		}
	}
	// health_sweep is deliberately excluded from the failure line, so use a job
	// that is actually counted there.
	record("balance_sweep", now.Add(-10*time.Minute))
	record("backup_create", now.Add(-100*time.Hour))

	msg := captureDigest(t, db, now)
	if !strings.Contains(msg, "近24小时任务") {
		t.Fatalf("attempt line should still print:\n%s", msg)
	}
	if !strings.Contains(msg, "任务静默: backup_create 已 4 天未运行") {
		t.Fatalf("digest should name the silent job:\n%s", msg)
	}
}

// The line is for anomalies only; a healthy install must not grow a permanent
// "任务静默: (none)" row.
func TestDailySummaryOmitsSilentLineWhenAllJobsRun(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 23, 45, 0, 0, time.UTC)
	for _, job := range []string{"health_sweep", "backup_create"} {
		if err := db.RecordJobRun(job, now.Add(-time.Hour), time.Second, nil, nil); err != nil {
			t.Fatalf("record %s: %v", job, err)
		}
	}

	msg := captureDigest(t, db, now)
	if strings.Contains(msg, "任务静默") {
		t.Fatalf("no silent line expected when every job ran:\n%s", msg)
	}
}

// The health line has to be a partition of the channel list: an operator reading
// it next to 渠道总数 should be able to add the numbers up. Two things used to
// break that. Auto-disabled channels were printed as a fifth sibling category
// even though DeriveHealthState already reports them as unhealthy, so the same
// channel was counted twice and the line could total more than the channels that
// exist. Never-probed channels (HealthStateUnknown) were counted nowhere, so a
// fresh install silently dropped them and the line could total less.
func TestDailySummaryHealthLinePartitionsChannels(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 23, 45, 0, 0, time.UTC)
	seed := []struct {
		name   string
		status string
		apply  func(id int64) error
	}{
		{"健康站", domain.StatusEnabled, func(id int64) error {
			return db.Channel.RecordProbeSuccess(id, now.Add(-time.Hour))
		}},
		{"慢站", domain.StatusEnabled, func(id int64) error {
			return db.Channel.RecordProbeSuccessWithVerdict(id, now.Add(-time.Hour), domain.CategoryProbeSlow)
		}},
		{"故障站", domain.StatusEnabled, func(id int64) error {
			return db.Channel.RecordProbeFailure(id, now.Add(-time.Hour), domain.CategoryUpstreamFailure)
		}},
		{"自动禁用站", domain.StatusAutoDisabled, nil},
		{"手动禁用站", domain.StatusDisabled, nil},
		{"还没探测过的站", domain.StatusEnabled, nil},
	}
	for _, s := range seed {
		id, err := db.Channel.Create(&domain.Channel{Name: s.name, Status: s.status, BaseURL: "https://" + s.name + ".example"})
		if err != nil {
			t.Fatal(err)
		}
		if s.apply != nil {
			if err := s.apply(id); err != nil {
				t.Fatal(err)
			}
		}
	}

	msg := captureDigest(t, db, now)
	if !strings.Contains(msg, "渠道总数: 6") {
		t.Fatalf("digest should report six channels:\n%s", msg)
	}
	const want = "健康: 1 · 降级: 1 · 不健康: 2（其中自动禁用 1） · 已禁用: 1 · 未探测: 1"
	if !strings.Contains(msg, want) {
		t.Fatalf("health line should be a partition with auto-disabled annotated:\nwant %q\ngot:\n%s", want, msg)
	}
}

// Zero-valued categories stay out of the line: a permanently empty bucket is the
// same filler that made the old low-balance row useless.
func TestDailySummaryOmitsZeroUnknownAndAutoDisabled(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 23, 45, 0, 0, time.UTC)
	for _, name := range []string{"站点甲", "站点乙"} {
		id, err := db.Channel.Create(&domain.Channel{Name: name, Status: domain.StatusEnabled, BaseURL: "https://" + name + ".example"})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Channel.RecordProbeSuccess(id, now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
	}

	msg := captureDigest(t, db, now)
	const want = "健康: 2 · 降级: 0 · 不健康: 0 · 已禁用: 0"
	if !strings.Contains(msg, want) {
		t.Fatalf("health line should omit zero unknown/auto buckets:\nwant %q\ngot:\n%s", want, msg)
	}
	for _, bad := range []string{"未探测", "自动禁用"} {
		if strings.Contains(msg, bad) {
			t.Fatalf("digest should not print %q when the bucket is empty:\n%s", bad, msg)
		}
	}
}
