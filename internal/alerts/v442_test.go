package alerts

import (
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// TestChannelAvailabilityIgnoresDisabledChannels guards the fix for alert
// noise from channels already out of rotation. An auto-disabled (or manually
// disabled) channel keeps getting probed for recovery, so its windowed probe
// availability stays low; counting it re-fired "渠道可用性过低" every window for
// a channel the operator was already told is disabled. Only enabled channels
// should feed the rule.
func TestChannelAvailabilityIgnoresDisabledChannels(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	now := time.Now().UTC()
	rule := store.AlertRule{Name: "avail", Metric: MetricChannelAvailability, Operator: "lt", Threshold: 0.95, WindowSeconds: 1800, Enabled: true}

	// Disabled channel: only failures -> availability 0, but must be ignored.
	disabledID, err := db.Channel.Create(&domain.Channel{Name: "disabled-ch", Status: domain.StatusAutoDisabled})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if err := db.HealthHistory.Append(disabledID, "probe", false, 0, domain.CategoryUpstreamFailure, now.Add(-time.Duration(i+1)*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}

	svc := New(db, nil)
	// With only a disabled low-availability channel, nothing qualifies.
	if got := svc.computeMinAvailability([]store.AlertRule{rule}); got != 1 {
		t.Fatalf("disabled channel dragged availability to %v, want 1", got)
	}
	if fp := svc.availabilityFingerprint(rule); fp != "" {
		t.Fatalf("disabled channel produced fingerprint %q, want empty", fp)
	}
	if detail := svc.lowAvailabilityDetail(rule); detail != "" {
		t.Fatalf("disabled channel appeared in detail: %s", detail)
	}

	// Enabled channel with low availability must still fire.
	enabledID, err := db.Channel.Create(&domain.Channel{Name: "enabled-ch", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := db.HealthHistory.Append(enabledID, "probe", true, 100, "", now.Add(-time.Duration(i+3)*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 3; i++ {
		if err := db.HealthHistory.Append(enabledID, "probe", false, 0, domain.CategoryUpstreamFailure, now.Add(-time.Duration(i+1)*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}

	if got := svc.computeMinAvailability([]store.AlertRule{rule}); got >= 0.95 {
		t.Fatalf("enabled low-availability channel not detected: %v", got)
	}
	detail := svc.lowAvailabilityDetail(rule)
	if !strings.Contains(detail, "enabled-ch") {
		t.Fatalf("enabled channel missing from detail: %s", detail)
	}
	if strings.Contains(detail, "disabled-ch") {
		t.Fatalf("disabled channel leaked into detail: %s", detail)
	}
}
