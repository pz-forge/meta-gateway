package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/webhook"
)

type flakyNotifier struct {
	failures int
	calls    int
}

func (n *flakyNotifier) SendAlertResult(_ context.Context, _ webhook.AlertLevel, _, _ string) webhook.AlertResult {
	n.calls++
	if n.failures > 0 {
		n.failures--
		return webhook.AlertResult{Delivered: false, Reason: "delivery_failed"}
	}
	return webhook.AlertResult{Delivered: true}
}

func alertTestDB(t *testing.T) *store.DB {
	t.Helper()
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func runProbeFailure(t *testing.T, db *store.DB, channelID int64, at time.Time) {
	t.Helper()
	if err := db.Channel.RecordProbeFailure(channelID, at, domain.CategoryUpstreamFailure); err != nil {
		t.Fatal(err)
	}
	if err := db.HealthHistory.Append(channelID, "probe", false, 0, domain.CategoryUpstreamFailure, at); err != nil {
		t.Fatal(err)
	}
}

func channelErrorRule(t *testing.T, db *store.DB) {
	t.Helper()
	rule := &store.AlertRule{
		Name:               "ch-error",
		Metric:             MetricChannelError,
		Operator:           "gt",
		Threshold:          0,
		CooldownSeconds:    1800,
		RepeatAfterSeconds: 86400,
		Level:              "warning",
		Enabled:            true,
	}
	if err := db.AlertRule.Upsert(rule); err != nil {
		t.Fatal(err)
	}
}

// A failed delivery (webhook / Telegram down for a moment) used to consume the
// repeat window: the event was recorded with delivered=false and never
// retried, silencing the alert for repeat_after_seconds (24h by default).
// Production alert_events id 113 (2026-12-21 01:16, delivery_failed) was exactly
// this. Now a failed delivery leaves the repeat baseline empty so the next
// cooldown tick attempts again.
func TestUndeliveredAlertRetriesAfterCooldown(t *testing.T) {
	db := alertTestDB(t)
	ch, err := db.Channel.Create(&domain.Channel{Name: "ch-dead", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC()
	runProbeFailure(t, db, ch, base.Add(-2*time.Minute))
	runProbeFailure(t, db, ch, base.Add(-time.Minute))
	channelErrorRule(t, db)

	notifier := &flakyNotifier{failures: 1}
	svc := New(db, notifier)
	svc.now = func() time.Time { return base }
	svc.Tick(context.Background())
	if notifier.calls != 1 {
		t.Fatalf("first tick calls = %d, want 1", notifier.calls)
	}

	// Skip cooldown: same unchanged alert must be attempted again.
	svc.now = func() time.Time { return base.Add(31 * time.Minute) }
	svc.Tick(context.Background())
	if notifier.calls != 2 {
		t.Fatalf("retry after failed delivery: calls = %d, want 2", notifier.calls)
	}

	// Delivered now, same content: repeat_after_seconds suppresses the next tick.
	svc.now = func() time.Time { return base.Add(62 * time.Minute) }
	svc.Tick(context.Background())
	if notifier.calls != 2 {
		t.Fatalf("after successful delivery same content should stay quiet: calls = %d, want 2", notifier.calls)
	}
}

// Once the alert clears (the channel recovers), a fresh outage must page
// again. Keeping the old repeat baseline would let the subset rule treat the
// new {A} as unchanged from the old {A} and silence it for 24h.
func TestRecoveredAlertStartsFreshRepeatWindow(t *testing.T) {
	db := alertTestDB(t)
	ch, err := db.Channel.Create(&domain.Channel{Name: "ch-dead", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC()
	runProbeFailure(t, db, ch, base.Add(-2*time.Minute))
	runProbeFailure(t, db, ch, base.Add(-time.Minute))
	channelErrorRule(t, db)

	rec := &recordingNotifier{}
	svc := New(db, rec)
	svc.now = func() time.Time { return base }
	svc.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("first outage fired = %d, want 1", len(rec.alerts))
	}

	// Channel recovers: rule stops firing, repeat baseline is dropped.
	if err := db.Channel.RecordProbeSuccess(ch, base.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	svc.now = func() time.Time { return base.Add(2 * time.Minute) }
	svc.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("healthy tick fired = %d, want 1", len(rec.alerts))
	}

	// Same channel breaks again later: a new incident, must page after cooldown.
	runProbeFailure(t, db, ch, base.Add(30*time.Minute))
	runProbeFailure(t, db, ch, base.Add(31*time.Minute))
	svc.now = func() time.Time { return base.Add(32 * time.Minute) }
	svc.Tick(context.Background())
	if len(rec.alerts) != 2 {
		t.Fatalf("fresh outage fired = %d, want 2", len(rec.alerts))
	}
}
