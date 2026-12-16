package store

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func v424TestChannel(t *testing.T, db *DB) int64 {
	t.Helper()
	siteID, err := db.Site.Create(&domain.Site{
		Name: "v424-site", BaseURL: "https://v424.example",
		Platform: "openai-compatible", Status: domain.StatusEnabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	credentialID, err := db.Credential.Create(&domain.Credential{
		SiteID: siteID, Kind: "api_key", SecretEnc: []byte("enc"), Status: domain.StatusEnabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	channelID, err := db.Channel.Create(&domain.Channel{
		SiteID: &siteID, CredentialID: &credentialID, Name: "v424-channel",
		BaseURL: "https://v424.example", ModelsCSV: "model-v424",
		GroupName: "default", Weight: 100, Status: domain.StatusEnabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	return channelID
}

func TestAutoIgnoreStaleModelChanges(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	channelID := v424TestChannel(t, db)
	now := time.Now().UTC()
	insert := func(name, kind, status string, age time.Duration) {
		t.Helper()
		if _, err := db.Exec(
			`INSERT INTO model_changes(channel_id, model_name, kind, status, detected_at, miss_count, flap_count) VALUES(?,?,?,?,?,0,0)`,
			channelID, name, kind, status, now.Add(-age).Format(time.RFC3339Nano),
		); err != nil {
			t.Fatal(err)
		}
	}
	insert("old-removed", "removed", "pending", 10*24*time.Hour)
	insert("old-added", "added", "pending", 10*24*time.Hour)
	insert("fresh-removed", "removed", "pending", 2*24*time.Hour)
	insert("old-applied", "removed", "applied", 10*24*time.Hour)

	ignored, err := db.AutoIgnoreStaleModelChanges(7)
	if err != nil {
		t.Fatal(err)
	}
	if ignored != 1 {
		t.Fatalf("ignored = %d, want 1", ignored)
	}
	got := map[string]string{}
	rows, err := db.Query(`SELECT model_name, status FROM model_changes`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, status string
		if err := rows.Scan(&name, &status); err != nil {
			t.Fatal(err)
		}
		got[name] = status
	}
	if got["old-removed"] != "ignored" {
		t.Errorf("old-removed status = %q, want ignored", got["old-removed"])
	}
	if got["old-added"] != "pending" {
		t.Errorf("old-added status = %q, want pending (only removals are auto-ignored)", got["old-added"])
	}
	if got["fresh-removed"] != "pending" {
		t.Errorf("fresh-removed status = %q, want pending", got["fresh-removed"])
	}
	if got["old-applied"] != "applied" {
		t.Errorf("old-applied status = %q, want applied", got["old-applied"])
	}
}

func TestProbeSlowVerdictDoesNotLookLikeError(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	channelID := v424TestChannel(t, db)
	now := time.Now().UTC()

	if err := db.Channel.RecordProbeFailure(channelID, now, domain.CategoryUpstreamFailure); err != nil {
		t.Fatal(err)
	}
	if err := db.Channel.RecordProbeSuccessWithVerdict(channelID, now.Add(time.Minute), domain.CategoryProbeSlow); err != nil {
		t.Fatal(err)
	}
	overviews, err := db.Channel.ListOverviews(now.Add(2 * time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	var overview *domain.ChannelOverview
	for i := range overviews {
		if overviews[i].Channel.ID == channelID {
			overview = &overviews[i]
			break
		}
	}
	if overview == nil {
		t.Fatal("channel missing from overviews")
	}
	if overview.LastProbeError != "" {
		t.Fatalf("last_probe_error = %q, want empty for probe_slow", overview.LastProbeError)
	}
	if overview.LastProbeVerdict != domain.CategoryProbeSlow {
		t.Fatalf("last_probe_verdict = %q, want %q", overview.LastProbeVerdict, domain.CategoryProbeSlow)
	}
	if overview.LastProbeOK != true {
		t.Fatal("last_probe_ok = false, want true for probe_slow")
	}
	if got := DeriveHealthState(*overview); got != domain.HealthStateDegraded {
		t.Fatalf("health state = %q, want degraded", got)
	}
	if got := DeriveHealthReason(*overview); got != "probe_slow" {
		t.Fatalf("health reason = %q, want probe_slow", got)
	}

	// A real failure clears the slow verdict and records the error.
	if err := db.Channel.RecordProbeFailure(channelID, now.Add(3*time.Minute), domain.CategoryUpstreamFailure); err != nil {
		t.Fatal(err)
	}
	overviews, err = db.Channel.ListOverviews(now.Add(4 * time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	for i := range overviews {
		if overviews[i].Channel.ID == channelID {
			overview = &overviews[i]
			break
		}
	}
	if overview.LastProbeError != domain.CategoryUpstreamFailure {
		t.Fatalf("last_probe_error = %q, want upstream_failure", overview.LastProbeError)
	}
	if overview.LastProbeVerdict != "" {
		t.Fatalf("last_probe_verdict = %q, want empty after failure", overview.LastProbeVerdict)
	}
}

func TestJobRunsRecordLatestRecentAndPrune(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	base := time.Now().UTC()
	if err := db.RecordJobRun("db_gc", base.Add(-48*time.Hour), 120*time.Millisecond, nil, map[string]any{"freed": 3}); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordJobRun("db_gc", base.Add(-time.Hour), 80*time.Millisecond, nil, map[string]any{"freed": 1}); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordJobRun("discovery_refresh", base.Add(-30*time.Minute), time.Second,
		errBoom{}, map[string]any{"failure": 2}); err != nil {
		t.Fatal(err)
	}

	latest, err := db.LatestJobRuns()
	if err != nil {
		t.Fatal(err)
	}
	if len(latest) != 2 {
		t.Fatalf("latest len = %d, want 2", len(latest))
	}
	byJob := map[string]JobRun{}
	for _, run := range latest {
		byJob[run.Job] = run
	}
	if byJob["db_gc"].Status != "ok" || byJob["db_gc"].DurationMs != 80 {
		t.Errorf("latest db_gc = %+v, want ok/80ms", byJob["db_gc"])
	}
	if byJob["discovery_refresh"].Status != "failed" || byJob["discovery_refresh"].Error == "" {
		t.Errorf("latest discovery_refresh = %+v, want failed with error text", byJob["discovery_refresh"])
	}
	recent, err := db.RecentJobRuns(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(recent) != 3 {
		t.Fatalf("recent len = %d, want 3", len(recent))
	}
	if recent[0].Job != "discovery_refresh" {
		t.Fatalf("newest run job = %q, want discovery_refresh", recent[0].Job)
	}
	deleted, err := db.PruneJobRuns(base.Add(-24 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Fatalf("pruned = %d, want 1", deleted)
	}
	recent, err = db.RecentJobRuns(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(recent) != 2 {
		t.Fatalf("recent after prune = %d, want 2", len(recent))
	}
}

type errBoom struct{}

func (errBoom) Error() string { return "boom" }
