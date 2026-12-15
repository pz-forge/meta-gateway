package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func TestFiredAlertEventPersistedAndCooldownRestored(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "e-fail", ChannelID: 1, Status: 500, ErrorBrief: "upstream_status_500", CompletionOutcome: "failed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ProxyLog.Insert(&domain.ProxyLog{RequestID: "e-ok", ChannelID: 1, Status: 200, CompletionOutcome: "ok"}); err != nil {
		t.Fatal(err)
	}
	if err := db.AlertRule.Upsert(&store.AlertRule{
		Name: "fail rate", Metric: MetricRequestFailRate, Operator: "gt",
		Threshold: 0.1, WindowSeconds: 3600, CooldownSeconds: 900,
		Level: "warning", Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}
	var ruleID int64
	if err := db.QueryRow(`SELECT id FROM alert_rules WHERE name = 'fail rate'`).Scan(&ruleID); err != nil {
		t.Fatal(err)
	}

	rec := &recordingNotifier{}
	s := New(db, rec)
	base := time.Now().UTC()
	s.now = func() time.Time { return base }
	s.Tick(context.Background())
	if len(rec.alerts) != 1 {
		t.Fatalf("alerts fired = %d, want 1", len(rec.alerts))
	}

	events, err := db.ListAlertEvents(10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 {
		t.Fatalf("events = %+v, want 1", events)
	}
	ev := events[0]
	if ev.RuleID != ruleID || ev.RuleName != "fail rate" || ev.Metric != MetricRequestFailRate ||
		!ev.Delivered || !ev.FiredAt.Equal(base) {
		t.Fatalf("event = %+v", ev)
	}

	// A fresh service (simulating a process restart) must restore the cooldown
	// from the persisted event: even with the sustained window already met, the
	// rule must not fire again inside the 900s cooldown.
	rec2 := &recordingNotifier{}
	restarted := New(db, rec2)
	restarted.now = func() time.Time { return base.Add(200 * time.Second) }
	restarted.sustainedSince[ruleID] = base
	restarted.Tick(context.Background())
	if len(rec2.alerts) != 0 {
		t.Fatalf("alert re-fired after restart inside cooldown: %d", len(rec2.alerts))
	}
	// After the cooldown elapses it may fire again, and a second event is stored.
	restarted.now = func() time.Time { return base.Add(1200 * time.Second) }
	restarted.sustainedSince[ruleID] = base.Add(1000 * time.Second)
	restarted.Tick(context.Background())
	if len(rec2.alerts) != 1 {
		t.Fatalf("alert did not re-fire after restored cooldown: %d", len(rec2.alerts))
	}
	events, err = db.ListAlertEvents(10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("events after re-fire = %d, want 2", len(events))
	}
}
