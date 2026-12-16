package alerts

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

func TestModelChangeMetricsRespectRuleWindow(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	channelID, err := db.Channel.Create(&domain.Channel{Name: "ch-window", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	insert := func(model string, detected time.Time, missCount int) {
		t.Helper()
		if _, err := db.Exec(`INSERT INTO model_changes(channel_id, model_name, kind, status, detected_at, candidates_json, miss_count, flap_count, partial_keys) VALUES(?, ?, 'removed', 'pending', ?, '[]', ?, 0, 0)`,
			channelID, model, detected.Format(time.RFC3339Nano), missCount); err != nil {
			t.Fatal(err)
		}
	}
	insert("stale-model", now.Add(-48*time.Hour), store.ModelChangeConfirmSynces)
	rule := store.AlertRule{Name: "mc", Metric: MetricModelChangeRemoved, Operator: "gt", WindowSeconds: 3600, Enabled: true}
	svc := New(db, nil)
	metrics := svc.computeMetrics(context.Background(), []store.AlertRule{rule})
	if got := metrics[MetricModelChangeRemoved]; got != 0 {
		t.Fatalf("stale pending removal counted: %v", got)
	}
	if detail := svc.modelChangeDetail(rule); detail != "" {
		t.Fatalf("stale removal appeared in detail: %s", detail)
	}

	insert("unconfirmed-model", now, store.ModelChangeConfirmSynces-1)
	metrics = svc.computeMetrics(context.Background(), []store.AlertRule{rule})
	if got := metrics[MetricModelChangeRemoved]; got != 0 {
		t.Fatalf("single-snapshot removal counted: %v", got)
	}
	if detail := svc.modelChangeDetail(rule); strings.Contains(detail, "unconfirmed-model") {
		t.Fatalf("unconfirmed removal appeared in detail: %s", detail)
	}

	insert("fresh-model", now, store.ModelChangeConfirmSynces)
	metrics = svc.computeMetrics(context.Background(), []store.AlertRule{rule})
	if got := metrics[MetricModelChangeRemoved]; got != 1 {
		t.Fatalf("fresh pending removal = %v, want 1", got)
	}
	detail := svc.modelChangeDetail(rule)
	if !strings.Contains(detail, "fresh-model") || strings.Contains(detail, "stale-model") {
		t.Fatalf("detail did not filter by window: %s", detail)
	}
	if !strings.Contains(detail, "窗口 1h") || !strings.Contains(detail, "连续缺失 3 次") {
		t.Fatalf("detail missing window/confirmation label: %s", detail)
	}
	if strings.Contains(detail, "unconfirmed-model") {
		t.Fatalf("unconfirmed removal appeared in detail: %s", detail)
	}
}

func TestChannelErrorRequiresConsecutiveProbeFailures(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	channelID, err := db.Channel.Create(&domain.Channel{Name: "ch-flaky", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	svc := New(db, nil)
	now := time.Now().UTC()
	if err := db.Channel.RecordProbeFailure(channelID, now, domain.CategoryUpstreamFailure); err != nil {
		t.Fatal(err)
	}
	if err := db.HealthHistory.Append(channelID, "probe", false, 0, domain.CategoryUpstreamFailure, now); err != nil {
		t.Fatal(err)
	}
	if got := svc.computeChannelError(); got != 0 {
		t.Fatalf("single failed probe tripped channel_error: %v", got)
	}
	if detail := svc.channelErrorDetail(); detail != "" {
		t.Fatalf("single failed probe appeared in detail: %s", detail)
	}

	if err := db.Channel.RecordProbeFailure(channelID, now.Add(time.Minute), domain.CategoryUpstreamFailure); err != nil {
		t.Fatal(err)
	}
	if err := db.HealthHistory.Append(channelID, "probe", false, 0, domain.CategoryUpstreamFailure, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got := svc.computeChannelError(); got != 1 {
		t.Fatalf("two consecutive failures did not trip channel_error: %v", got)
	}
	if detail := svc.channelErrorDetail(); !strings.Contains(detail, "连续 2 次") {
		t.Fatalf("detail missing consecutive count: %s", detail)
	}

	// A passing probe breaks the streak.
	if err := db.HealthHistory.Append(channelID, "probe", true, 100, "", now.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got := svc.computeChannelError(); got != 0 {
		t.Fatalf("recovered channel still tripped channel_error: %v", got)
	}
}

func TestAvailabilityRequiresTwoFailures(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	channelID, err := db.Channel.Create(&domain.Channel{Name: "ch-avail", Status: domain.StatusEnabled})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	for i := 0; i < 8; i++ {
		if err := db.HealthHistory.Append(channelID, "probe", true, 100, "", now.Add(-time.Duration(i+2)*time.Minute)); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.HealthHistory.Append(channelID, "probe", false, 0, domain.CategoryUpstreamFailure, now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	rule := store.AlertRule{Name: "avail", Metric: MetricChannelAvailability, Operator: "lt", Threshold: 0.95, WindowSeconds: 1800, Enabled: true}
	svc := New(db, nil)
	if got := svc.computeMinAvailability([]store.AlertRule{rule}); got != 1 {
		t.Fatalf("single failure dragged availability to %v", got)
	}
	if detail := svc.lowAvailabilityDetail(rule); detail != "" {
		t.Fatalf("single failure appeared in detail: %s", detail)
	}

	if err := db.HealthHistory.Append(channelID, "probe", false, 0, domain.CategoryUpstreamFailure, now); err != nil {
		t.Fatal(err)
	}
	if got := svc.computeMinAvailability([]store.AlertRule{rule}); got >= 0.95 {
		t.Fatalf("two failures did not lower availability: %v", got)
	}
	if detail := svc.lowAvailabilityDetail(rule); !strings.Contains(detail, "可用性") {
		t.Fatalf("two failures missing from detail: %s", detail)
	}
}
