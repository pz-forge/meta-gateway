package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// TestChannelErrorRepeatSuppression covers the channel_error repeat key: the
// rendered message embeds the rolling consecutive-failure count and probe
// timestamp, so the message changes on every new failure even when the same
// channel stays broken. repeat_after_seconds must compare the failing-channel
// set instead and stay quiet inside the repeat window, including across a
// restart.
func TestChannelErrorRepeatSuppression(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	channelID, err := db.Channel.Create(&domain.Channel{Name: "ch-down", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC()
	recordFail := func(at time.Time) {
		t.Helper()
		if err := db.Channel.RecordProbeFailure(channelID, at, domain.CategoryUpstreamFailure); err != nil {
			t.Fatal(err)
		}
		if err := db.HealthHistory.Append(channelID, "probe", false, 0, domain.CategoryUpstreamFailure, at); err != nil {
			t.Fatal(err)
		}
	}
	recordFail(base.Add(-2 * time.Minute))
	recordFail(base.Add(-time.Minute))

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

	rec := &recordingNotifier{}
	svc := New(db, rec)
	svc.now = func() time.Time { return base }
	svc.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("first tick fired = %d, want 1", len(rec.alerts))
	}

	// One hour later (past the 30m cooldown, inside the 24h repeat window) a
	// third failure lands: the message's count and timestamp both change, the
	// channel set does not, so repeat suppression must hold.
	recordFail(base.Add(time.Hour))
	svc.now = func() time.Time { return base.Add(time.Hour) }
	svc.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("repeat inside 24h window delivered: %d, want 1", len(rec.alerts))
	}

	// A restart inside the window must also stay quiet.
	rec2 := &recordingNotifier{}
	restarted := New(db, rec2)
	restarted.now = func() time.Time { return base.Add(2 * time.Hour) }
	restarted.Tick(context.Background())
	if len(rec2.alerts) != 0 {
		t.Fatalf("restart re-delivered channel_error alert: %d, want 0", len(rec2.alerts))
	}

	// After the repeat window the still-broken channel fires again.
	svc.now = func() time.Time { return base.Add(25 * time.Hour) }
	svc.Tick(context.Background())
	if len(rec.alerts) != 2 {
		t.Fatalf("repeat after window = %d, want 2", len(rec.alerts))
	}
}

// TestChannelAvailabilityRepeatSuppression covers the channel_availability
// repeat key: the message embeds the rolling availability percentage and
// ok/total probe counts, which shift every sweep. Repeating must compare the
// set of qualifying channels below threshold instead.
func TestChannelAvailabilityRepeatSuppression(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	channelID, err := db.Channel.Create(&domain.Channel{Name: "ch-flaky", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC()
	record := func(at time.Time, ok bool) {
		t.Helper()
		verdict := domain.CategoryUpstreamFailure
		if ok {
			verdict = ""
		}
		if err := db.HealthHistory.Append(channelID, "probe", ok, 100, verdict, at); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 8; i++ {
		record(base.Add(-10*time.Minute+time.Duration(i)*10*time.Second), true)
	}
	record(base.Add(-2*time.Minute), false)
	record(base.Add(-time.Minute), false)

	rule := &store.AlertRule{
		Name:               "ch-availability",
		Metric:             MetricChannelAvailability,
		Operator:           "lt",
		Threshold:          0.95,
		WindowSeconds:      86400,
		CooldownSeconds:    3600,
		RepeatAfterSeconds: 86400,
		Level:              "warning",
		Enabled:            true,
	}
	if err := db.AlertRule.Upsert(rule); err != nil {
		t.Fatal(err)
	}

	rec := &recordingNotifier{}
	svc := New(db, rec)
	svc.now = func() time.Time { return base }
	svc.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("first tick fired = %d, want 1", len(rec.alerts))
	}

	// A new successful probe rolls the percentage and ok/total counts in the
	// message (80% -> 84.6%), but the qualifying low-availability channel set
	// is unchanged, so the alert is suppressed inside the 24h repeat window.
	for i := 0; i < 3; i++ {
		record(base.Add(30*time.Minute+time.Duration(i)*time.Second), true)
	}
	svc.now = func() time.Time { return base.Add(70 * time.Minute) }
	svc.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("repeat inside 24h window delivered: %d, want 1", len(rec.alerts))
	}

	// Restart inside the window stays quiet too.
	rec2 := &recordingNotifier{}
	restarted := New(db, rec2)
	restarted.now = func() time.Time { return base.Add(80 * time.Minute) }
	restarted.Tick(context.Background())
	if len(rec2.alerts) != 0 {
		t.Fatalf("restart re-delivered channel_availability alert: %d, want 0", len(rec2.alerts))
	}

	// After the repeat window a still-qualifying channel fires again.
	record(base.Add(24*time.Hour), false)
	record(base.Add(24*time.Hour+time.Minute), false)
	svc.now = func() time.Time { return base.Add(25 * time.Hour) }
	svc.Tick(context.Background())
	if len(rec.alerts) != 2 {
		t.Fatalf("repeat after window = %d, want 2", len(rec.alerts))
	}
}
