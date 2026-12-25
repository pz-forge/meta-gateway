package financesweep

import (
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/store"
)

// A webhook that fails part of the day drops alerts with no trace except
// alert_events.delivered=0, a field only the console's alert list shows. The
// digest is the one message read daily, so it has to mention a partial outage of
// the alerting path — otherwise you learn about it from the alert you never got.
func TestDailySummaryReportsUndeliveredAlerts(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		if err := db.InsertAlertEvent(&store.AlertEvent{
			RuleName: "渠道可用性过低", FiredAt: now.Add(-time.Duration(i+1) * time.Hour), Delivered: true,
		}); err != nil {
			t.Fatalf("insert delivered: %v", err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := db.InsertAlertEvent(&store.AlertEvent{
			RuleName: "渠道可用性过低", FiredAt: now.Add(-time.Duration(i+1) * time.Minute),
			Delivered: false, DeliveryError: "telegram: read tcp 10.0.0.2:443: i/o timeout",
		}); err != nil {
			t.Fatalf("insert undelivered: %v", err)
		}
	}

	msg := captureDigest(t, db, now)
	if !strings.Contains(msg, "近24小时告警投递失败 2 条") {
		t.Fatalf("digest missing alert delivery line:\n%s", msg)
	}
	if !strings.Contains(msg, "渠道可用性过低 ×2") {
		t.Fatalf("digest missing per-rule breakdown:\n%s", msg)
	}
	if !strings.Contains(msg, "最近失败原因：telegram: read tcp") {
		t.Fatalf("digest missing delivery reason:\n%s", msg)
	}
}

// The digest arriving at all proves the webhook worked at 03:00; a daily
// "0 条失败" line would be noise, so a clean window stays silent.
func TestDailySummarySilentWhenAlertsAllDelivered(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	if err := db.InsertAlertEvent(&store.AlertEvent{
		RuleName: "渠道可用性过低", FiredAt: now.Add(-time.Hour), Delivered: true,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	msg := captureDigest(t, db, now)
	if strings.Contains(msg, "告警投递失败") {
		t.Fatalf("clean window must not mention delivery failures:\n%s", msg)
	}
}

// "no_notifier" means no webhook was configured yet — a setup state, not a
// dropped alert, and the digest was not even sent in that window.
func TestDailySummaryIgnoresNeverAttemptedDeliveries(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	if err := db.InsertAlertEvent(&store.AlertEvent{
		RuleName: "渠道探测失败", FiredAt: now.Add(-time.Hour), Delivered: false, DeliveryError: "no_notifier",
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	msg := captureDigest(t, db, now)
	if strings.Contains(msg, "告警投递失败") {
		t.Fatalf("no_notifier rows must not be reported as failures:\n%s", msg)
	}
}

// Long transport errors must not push the digest over the message limit.
func TestDailySummaryClipsDeliveryReason(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })

	now := time.Date(2026, 12, 25, 3, 0, 0, 0, time.UTC)
	long := "telegram: Post \"https://api.telegram.org/bot123/sendMessage\": " + strings.Repeat("x", 300) + ": EOF"
	if err := db.InsertAlertEvent(&store.AlertEvent{
		RuleName: "渠道探测失败", FiredAt: now.Add(-time.Minute), Delivered: false, DeliveryError: long,
	}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	msg := captureDigest(t, db, now)
	for _, line := range strings.Split(msg, "\n") {
		if strings.Contains(line, "最近失败原因：") {
			if n := len([]rune(line)); n > 140 {
				t.Fatalf("delivery reason line too long (%d runes): %s", n, line)
			}
			return
		}
	}
	t.Fatalf("digest missing clipped delivery reason:\n%s", msg)
}
