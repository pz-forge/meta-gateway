package store

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func TestHealthHistoryPruneOKKeepsFailures(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ch := &domain.Channel{Name: "v420-health", Status: domain.StatusEnabled}
	channelID, err := db.Channel.Create(ch)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	old := now.AddDate(0, 0, -10)
	if err := db.HealthHistory.Append(channelID, "probe", true, 90, "", old); err != nil {
		t.Fatal(err)
	}
	if err := db.HealthHistory.Append(channelID, "probe", false, 0, "error_500", old); err != nil {
		t.Fatal(err)
	}
	if err := db.HealthHistory.Append(channelID, "probe", true, 80, "", now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	deleted, err := db.HealthHistory.PruneOK(now.AddDate(0, 0, -7))
	if err != nil {
		t.Fatalf("prune ok: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted = %d, want 1 (only the old ok probe)", deleted)
	}
	var okOld, okNew, failOld int
	if err := db.QueryRow(`SELECT COUNT(*) FROM channel_health_history WHERE ok = 1 AND probed_at < ?`, old.Add(time.Hour).Format(time.RFC3339Nano)).Scan(&okOld); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM channel_health_history WHERE ok = 1 AND probed_at >= ?`, now.AddDate(0, 0, -1).Format(time.RFC3339Nano)).Scan(&okNew); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM channel_health_history WHERE ok = 0`).Scan(&failOld); err != nil {
		t.Fatal(err)
	}
	if okOld != 0 || okNew != 1 || failOld != 1 {
		t.Fatalf("okOld=%d okNew=%d failOld=%d, want 0/1/1", okOld, okNew, failOld)
	}
}

func TestRuntimeSettingsHealthMaxIntervalRoundTrip(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	row, err := db.RuntimeSettings.Get()
	if err != nil {
		t.Fatalf("get default: %v", err)
	}
	if row.HealthSweepMaxIntervalSeconds != -1 {
		t.Fatalf("default max interval = %d, want -1 (inherit env default)", row.HealthSweepMaxIntervalSeconds)
	}
	row.HealthSweepMaxIntervalSeconds = 1800
	if err := db.RuntimeSettings.Save(row); err != nil {
		t.Fatalf("save: %v", err)
	}
	got, err := db.RuntimeSettings.Get()
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.HealthSweepMaxIntervalSeconds != 1800 {
		t.Fatalf("saved max interval = %d, want 1800", got.HealthSweepMaxIntervalSeconds)
	}
	if got.HealthSweepTimeoutSeconds != row.HealthSweepTimeoutSeconds {
		t.Fatalf("neighbouring column shifted: timeout=%d want %d", got.HealthSweepTimeoutSeconds, row.HealthSweepTimeoutSeconds)
	}
}
