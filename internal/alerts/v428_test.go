package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// TestModelChangeRepeatSuppressionUsesContentFingerprint pins the repeat
// suppression for model_change rules: repeat_after_seconds must compare a
// content fingerprint, not the rendered message, and that fingerprint must be
// at channel granularity. The rendered message embeds miss_count ("连续缺失 N
// 次") which keeps climbing while a model stays missing, and a churning upstream
// keeps adding new (channel, model) pairs — either would re-alert every cooldown
// and spam the operator on top of a permanently churning upstream.
func TestModelChangeRepeatSuppressionUsesContentFingerprint(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	channelID, err := db.Channel.Create(&domain.Channel{Name: "ch-churn", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC()
	insert := func(model string, missCount int) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO model_changes(channel_id, model_name, kind, status, detected_at, candidates_json, miss_count, flap_count, partial_keys) VALUES(?, ?, 'removed', 'pending', ?, '[]', ?, 0, 0)`,
			channelID, model, base.Format(time.RFC3339Nano), missCount); err != nil {
			t.Fatal(err)
		}
	}
	insert("gpt-4o", store.ModelChangeConfirmSynces)

	if err := db.AlertRule.Upsert(&store.AlertRule{
		Name: "mc-repeat", Metric: MetricModelChangeRemoved, Operator: "gt",
		Threshold: 0, WindowSeconds: 3600, CooldownSeconds: 3600, RepeatAfterSeconds: 86400,
		Level: "warning", Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}

	rec := &recordingNotifier{}
	s := New(db, rec)
	s.now = func() time.Time { return base }
	s.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("alerts fired = %d, want 1", len(rec.alerts))
	}

	// Same removed set, but miss_count climbs from 3 to 4 (the model is still
	// missing). The rendered message changes; the content fingerprint must not.
	if _, err := db.Exec(`UPDATE model_changes SET miss_count = 4 WHERE model_name = 'gpt-4o'`); err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return base.Add(3600 * time.Second) }
	s.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("unchanged removal set re-alerted after miss_count bump: %d, want 1", len(rec.alerts))
	}

	// A new model removed on the *same* channel must NOT re-alert: the
	// fingerprint is at channel granularity, so a churning upstream that keeps
	// dropping different models stays suppressed for the repeat window.
	insert("gpt-4o-mini", store.ModelChangeConfirmSynces)
	s.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("same-channel new removal re-alerted: %d, want 1", len(rec.alerts))
	}

	// A removal on a *different* channel changes the fingerprint and must fire.
	otherID, err := db.Channel.Create(&domain.Channel{Name: "ch-other", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO model_changes(channel_id, model_name, kind, status, detected_at, candidates_json, miss_count, flap_count, partial_keys) VALUES(?, ?, 'removed', 'pending', ?, '[]', ?, 0, 0)`,
		otherID, "claude-4", base.Format(time.RFC3339Nano), store.ModelChangeConfirmSynces); err != nil {
		t.Fatal(err)
	}
	s.Tick(context.Background())
	if len(rec.alerts) != 2 {
		t.Fatalf("new-channel removal did not fire: %d, want 2", len(rec.alerts))
	}
}
