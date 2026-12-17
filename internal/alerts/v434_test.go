package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// TestModelChangeRepeatKeyIgnoresWindowRoll pins the v4.34 fix: the repeat
// fingerprint must not change when the 24h rule window slides past an older
// confirmed removal, otherwise one churning upstream re-fires the alert every
// cooldown. A newly affected channel must still change the key and fire.
func TestModelChangeRepeatKeyIgnoresWindowRoll(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	oldID, err := db.Channel.Create(&domain.Channel{Name: "ch-old", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	newID, err := db.Channel.Create(&domain.Channel{Name: "ch-new", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 7, 14, 0, 0, 0, 0, time.UTC)
	insert := func(channelID int64, detected time.Time) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO model_changes(channel_id, model_name, kind, status, detected_at, candidates_json, miss_count, flap_count, partial_keys) VALUES(?, 'gpt-4o', 'removed', 'pending', ?, '[]', ?, 0, 0)`,
			channelID, detected.Format(time.RFC3339Nano), store.ModelChangeConfirmSynces); err != nil {
			t.Fatal(err)
		}
	}
	// ch-old's removal is confirmed before base; ch-new's is at base.
	insert(oldID, base.Add(-2*time.Hour))
	insert(newID, base)
	if err := db.AlertRule.Upsert(&store.AlertRule{
		Name: "mc-roll", Metric: MetricModelChangeRemoved, Operator: "gt",
		Threshold: 0, WindowSeconds: 86400, CooldownSeconds: 3600, RepeatAfterSeconds: 86400,
		Level: "warning", Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}

	rec := &recordingNotifier{}
	svc := New(db, rec)
	now := base
	svc.now = func() time.Time { return now }

	svc.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("first tick fired = %d, want 1", len(rec.alerts))
	}

	// One hour later the fingerprint is unchanged → repeat suppression holds.
	now = base.Add(time.Hour)
	svc.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("tick inside repeat window fired again: %d, want 1", len(rec.alerts))
	}

	// 22.5h later ch-old's removal has slid out of the 24h window (the metric
	// value stays > 0 thanks to ch-new). The fingerprint must stay the same.
	now = base.Add(22*time.Hour + 30*time.Minute)
	svc.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("window roll re-fired model_change alert: %d, want 1", len(rec.alerts))
	}

	// A newly affected channel still changes the key and fires.
	thirdID, err := db.Channel.Create(&domain.Channel{Name: "ch-third", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	insert(thirdID, now)
	svc.Tick(context.Background())
	if len(rec.alerts) != 2 {
		t.Fatalf("newly affected channel did not fire: %d, want 2", len(rec.alerts))
	}
}
