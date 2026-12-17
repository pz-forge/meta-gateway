package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// TestModelChangeRestartDoesNotRedeliver pins the startup fix: a restart must
// restore the model_change repeat key as the content fingerprint, not the
// rendered message, so the first Tick after a restart does not re-deliver an
// alert that repeat_after_seconds should have absorbed.
func TestModelChangeRestartDoesNotRedeliver(t *testing.T) {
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
	if _, err := db.Exec(`INSERT INTO model_changes(channel_id, model_name, kind, status, detected_at, candidates_json, miss_count, flap_count, partial_keys) VALUES(?, 'gpt-4o', 'removed', 'pending', ?, '[]', ?, 0, 0)`,
		channelID, base.Format(time.RFC3339Nano), store.ModelChangeConfirmSynces); err != nil {
		t.Fatal(err)
	}
	if err := db.AlertRule.Upsert(&store.AlertRule{
		Name: "mc-restart", Metric: MetricModelChangeRemoved, Operator: "gt",
		Threshold: 0, WindowSeconds: 3600, CooldownSeconds: 3600, RepeatAfterSeconds: 86400,
		Level: "warning", Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}

	rec1 := &recordingNotifier{}
	first := New(db, rec1)
	first.now = func() time.Time { return base }
	first.Tick(context.Background())
	if len(rec1.alerts) != 1 {
		t.Fatalf("first tick fired = %d, want 1", len(rec1.alerts))
	}

	// Simulate a restart one hour later (past cooldown, still inside the 24h
	// repeat window). The restored fingerprint must match, so no re-delivery.
	rec2 := &recordingNotifier{}
	second := New(db, rec2)
	second.now = func() time.Time { return base.Add(time.Hour) }
	second.Tick(context.Background())
	if len(rec2.alerts) != 0 {
		t.Fatalf("restart re-delivered model_change alert: %d, want 0", len(rec2.alerts))
	}
}
