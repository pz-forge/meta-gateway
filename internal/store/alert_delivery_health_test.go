package store_test

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/store"
)

// A partially broken webhook (Telegram 429/5xx, a timeout) drops those alerts
// silently; the digest needs an exact count of what fired versus what landed.
func TestAlertDeliveryHealthCountsUndelivered(t *testing.T) {
	db := openTestDB(t)
	now := time.Now().UTC()
	insert := func(rule string, fired time.Time, delivered bool, deliveryErr string) {
		t.Helper()
		ev := &store.AlertEvent{
			RuleName: rule, Metric: "channel_error_rate", Level: "error",
			Message: "boom", FiredAt: fired, Delivered: delivered, DeliveryError: deliveryErr,
		}
		if err := db.InsertAlertEvent(ev); err != nil {
			t.Fatalf("insert alert event: %v", err)
		}
	}

	insert("渠道可用性过低", now.Add(-1*time.Hour), true, "")
	insert("渠道探测失败", now.Add(-30*time.Minute), true, "")
	insert("渠道可用性过低", now.Add(-20*time.Minute), false, "telegram: read tcp 10.0.0.2:443: i/o timeout")
	insert("渠道探测失败", now.Add(-10*time.Minute), false, "telegram: 502 Bad Gateway")
	// A deployment with no notifier configured: not a delivery failure.
	insert("渠道探测失败", now.Add(-5*time.Minute), false, "no_notifier")
	// Outside the window: not counted at all.
	insert("渠道探测失败", now.Add(-48*time.Hour), false, "telegram: old failure")

	h, err := db.AlertDeliveryHealthSince(now.Add(-24*time.Hour), 20)
	if err != nil {
		t.Fatalf("alert delivery health: %v", err)
	}
	if h.Fired != 5 {
		t.Fatalf("expected 5 fired in window, got %+v", h)
	}
	if h.Undelivered != 2 {
		t.Fatalf("expected 2 undelivered (no_notifier excluded), got %+v", h)
	}
	if len(h.Recent) != 2 {
		t.Fatalf("expected 2 samples, got %+v", h.Recent)
	}
	// Newest first, so the operator sees the freshest reason in the digest.
	if h.Recent[0].DeliveryError != "telegram: 502 Bad Gateway" {
		t.Fatalf("expected the newest failure first, got %+v", h.Recent)
	}
	if h.Recent[0].RuleName != "渠道探测失败" {
		t.Fatalf("expected rule name on the sample, got %+v", h.Recent[0])
	}
}

func TestAlertDeliveryHealthCleanWindow(t *testing.T) {
	db := openTestDB(t)
	now := time.Now().UTC()
	if err := db.InsertAlertEvent(&store.AlertEvent{
		RuleName: "渠道可用性过低", FiredAt: now.Add(-time.Hour), Delivered: true,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}
	h, err := db.AlertDeliveryHealthSince(now.Add(-24*time.Hour), 20)
	if err != nil {
		t.Fatalf("alert delivery health: %v", err)
	}
	if h.Fired != 1 || h.Undelivered != 0 || len(h.Recent) != 0 {
		t.Fatalf("unexpected health: %+v", h)
	}
}

func TestAlertDeliveryHealthCapsSamples(t *testing.T) {
	db := openTestDB(t)
	now := time.Now().UTC()
	for i := 0; i < 5; i++ {
		if err := db.InsertAlertEvent(&store.AlertEvent{
			RuleName: "渠道探测失败", FiredAt: now.Add(-time.Duration(i+1) * time.Minute),
			Delivered: false, DeliveryError: "telegram: 502",
		}); err != nil {
			t.Fatalf("insert: %v", err)
		}
	}
	h, err := db.AlertDeliveryHealthSince(now.Add(-24*time.Hour), 2)
	if err != nil {
		t.Fatalf("alert delivery health: %v", err)
	}
	if h.Undelivered != 5 {
		t.Fatalf("expected all 5 counted, got %+v", h)
	}
	if len(h.Recent) != 2 {
		t.Fatalf("expected samples capped at 2, got %d", len(h.Recent))
	}
}
