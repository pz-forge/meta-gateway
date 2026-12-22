package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// Production 2026-12-22: channel 46 was persistently unauthorized while
// channel 42 flaked. Every time 42 joined then left the failing set the
// channel_error repeat key changed ({46} -> {42,46} -> {46}) and the alert fired
// again for 46 after the 30m cooldown, ignoring repeat_after_seconds=86400.
// A shrinking set (a channel recovering) must not count as new content; only a
// newly affected channel should bypass repeat suppression.
func TestChannelErrorRecoveryDoesNotRePageKnownChannel(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	dead, err := db.Channel.Create(&domain.Channel{Name: "ch-dead", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	flaky, err := db.Channel.Create(&domain.Channel{Name: "ch-flaky", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC()
	fail := func(channelID int64, at time.Time) {
		t.Helper()
		if err := db.Channel.RecordProbeFailure(channelID, at, domain.CategoryUpstreamFailure); err != nil {
			t.Fatal(err)
		}
		if err := db.HealthHistory.Append(channelID, "probe", false, 0, domain.CategoryUpstreamFailure, at); err != nil {
			t.Fatal(err)
		}
	}
	fail(dead, base.Add(-2*time.Minute))
	fail(dead, base.Add(-time.Minute))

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

	// A second channel joins the failing set: new channel, fires again.
	fail(flaky, base.Add(31*time.Minute-time.Minute))
	fail(flaky, base.Add(31*time.Minute-30*time.Second))
	svc.now = func() time.Time { return base.Add(31 * time.Minute) }
	svc.Tick(context.Background())
	if len(rec.alerts) != 2 {
		t.Fatalf("new failing channel fired = %d, want 2", len(rec.alerts))
	}

	// The flaky channel recovers; the failing set shrinks to the already-known
	// dead channel and must stay quiet inside the 24h repeat window.
	if err := db.Channel.RecordProbeSuccess(flaky, base.Add(32*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := db.Channel.RecordProbeSuccess(flaky, base.Add(33*time.Minute)); err != nil {
		t.Fatal(err)
	}
	svc.now = func() time.Time { return base.Add(62 * time.Minute) }
	svc.Tick(context.Background())
	if len(rec.alerts) != 2 {
		t.Fatalf("recovery of another channel re-paged the known one: %d, want 2", len(rec.alerts))
	}

	// A brand-new failing channel still bypasses suppression immediately.
	other, err := db.Channel.Create(&domain.Channel{Name: "ch-new", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	fail(other, base.Add(94*time.Minute))
	fail(other, base.Add(95*time.Minute))
	svc.now = func() time.Time { return base.Add(96 * time.Minute) }
	svc.Tick(context.Background())
	if len(rec.alerts) != 3 {
		t.Fatalf("newly broken channel fired = %d, want 3", len(rec.alerts))
	}
}

func TestRepeatKeyUnchanged(t *testing.T) {
	cases := []struct {
		name      string
		metric    string
		last, cur string
		want      bool
	}{
		{"same set", MetricChannelError, "46|42", "46|42", true},
		{"shrunk set", MetricChannelError, "46|42", "46", true},
		{"swapped channel", MetricChannelError, "46", "42", false},
		{"superset has new channel", MetricChannelError, "46", "46|42", false},
		{"availability shrunk", MetricChannelAvailability, "46|42", "46", true},
		{"message equal", MetricRequestFailRate, "x", "x", true},
		{"message changed", MetricRequestFailRate, "x", "y", false},
		{"empty last", MetricChannelError, "", "46", false},
		{"empty current", MetricChannelError, "46", "", false},
	}
	for _, tc := range cases {
		if got := repeatKeyUnchanged(tc.metric, tc.last, tc.cur); got != tc.want {
			t.Errorf("%s: repeatKeyUnchanged(%q, %q, %q) = %v, want %v", tc.name, tc.metric, tc.last, tc.cur, got, tc.want)
		}
	}
}
