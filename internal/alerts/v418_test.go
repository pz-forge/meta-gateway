package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func TestRepeatAfterSecondsSuppressesIdenticalAlert(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "r-fail", ChannelID: 1, Status: 500, ErrorBrief: "upstream_status_500", CompletionOutcome: "failed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "r-ok", ChannelID: 1, Status: 200, CompletionOutcome: "ok"}); err != nil {
		t.Fatal(err)
	}
	if err := db.AlertRule.Upsert(&store.AlertRule{
		Name: "repeat fail rate", Metric: MetricRequestFailRate, Operator: "gt",
		Threshold: 0.1, WindowSeconds: 3600, CooldownSeconds: 300, RepeatAfterSeconds: 1800,
		Level: "warning", Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	var ruleID int64
	if err := db.QueryRow(`SELECT id FROM alert_rules WHERE name = 'repeat fail rate'`).Scan(&ruleID); err != nil {
		t.Fatal(err)
	}
	// Stored value survives a roundtrip.
	rule, err := db.AlertRule.Get(ruleID)
	if err != nil || rule == nil || rule.RepeatAfterSeconds != 1800 {
		t.Fatalf("rule repeat_after_seconds = %+v, %v", rule, err)
	}

	rec := &recordingNotifier{}
	s := New(db, rec)
	base := time.Now().UTC()
	s.now = func() time.Time { return base }
	s.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("alerts fired = %d, want 1", len(rec.alerts))
	}

	// Past the 300s cooldown but inside the 1800s repeat window with identical
	// content: must be suppressed.
	s.now = func() time.Time { return base.Add(600 * time.Second) }
	s.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("identical alert repeated inside repeat window: %d", len(rec.alerts))
	}

	// Past the repeat window: an unchanged alert may fire again.
	s.now = func() time.Time { return base.Add(1900 * time.Second) }
	s.Tick(context.Background())
	if len(rec.alerts) != 2 {
		t.Fatalf("alert did not fire after repeat window: %d", len(rec.alerts))
	}

	// Identical again just past the cooldown: suppressed by repeat window.
	s.now = func() time.Time { return base.Add(2250 * time.Second) }
	s.Tick(context.Background())
	if len(rec.alerts) != 2 {
		t.Fatalf("identical alert repeated inside second repeat window: %d", len(rec.alerts))
	}

	// Changed content (a second failing request changes the rendered message)
	// follows the normal cooldown and fires immediately.
	if _, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "r-fail-2", ChannelID: 1, Status: 500, ErrorBrief: "upstream_status_500", CompletionOutcome: "failed"}); err != nil {
		t.Fatal(err)
	}
	s.now = func() time.Time { return base.Add(2400 * time.Second) }
	s.Tick(context.Background())
	if len(rec.alerts) != 3 {
		t.Fatalf("changed alert did not fire after cooldown: %d", len(rec.alerts))
	}

	events, err := db.ListAlertEvents(10, ruleID)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 3 {
		t.Fatalf("events for rule = %d, want 3", len(events))
	}
	other, err := db.ListAlertEvents(10, ruleID+999)
	if err != nil {
		t.Fatal(err)
	}
	if len(other) != 0 {
		t.Fatalf("filtered events = %d, want 0", len(other))
	}
}
