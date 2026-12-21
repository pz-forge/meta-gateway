package alerts

import (
	"context"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
	"github.com/lan/meta-gateway/internal/webhook"
)

type reasonNotifier struct {
	delivered bool
	reason    string
}

func (r *reasonNotifier) SendAlertResult(_ context.Context, _ webhook.AlertLevel, _, _ string) webhook.AlertResult {
	return webhook.AlertResult{Delivered: r.delivered, Reason: r.reason}
}

// TestAlertEventStoresDeliveryFailureReason verifies that a failed alert
// delivery records the per-channel diagnosis (or the legacy delivery_failed
// fallback when the notifier has none) instead of an opaque failure flag.
func TestAlertEventStoresDeliveryFailureReason(t *testing.T) {
	cases := []struct {
		name   string
		reason string
		want   string
	}{
		{"channel reason", "telegram: HTTP 400: Bad Request: chat not found", "telegram: HTTP 400: Bad Request: chat not found"},
		{"empty reason falls back", "", "delivery_failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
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
				Name: "fail rate", Metric: MetricRequestFailRate, Operator: "gt",
				Threshold: 0.1, WindowSeconds: 3600, CooldownSeconds: 900,
				Level: "warning", Enabled: true,
			}); err != nil {
				t.Fatal(err)
			}
			rec := &reasonNotifier{delivered: false, reason: tc.reason}
			s := New(db, rec)
			base := time.Now().UTC()
			s.now = func() time.Time { return base }
			s.Tick(context.Background())

			events, err := db.ListAlertEvents(10, 0)
			if err != nil {
				t.Fatal(err)
			}
			if len(events) != 1 {
				t.Fatalf("events = %d, want 1", len(events))
			}
			ev := events[0]
			if ev.Delivered || ev.DeliveryError != tc.want {
				t.Fatalf("event delivered=%v delivery_error=%q, want false/%q", ev.Delivered, ev.DeliveryError, tc.want)
			}
		})
	}
}
