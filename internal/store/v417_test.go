package store

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func TestDecisionSnapshotCompression(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	large := []byte(`{"model":"alias","candidates":[` +
		strings.Repeat(`{"channel":{"id":1,"name":"c","models_csv":"a,b,c,d,e,f"},"score":0.5},`, 120) +
		`{"channel":{"id":2}}]}`)
	now := time.Now().UTC()
	if err := db.InsertDecisionSnapshot("req-large", "alias", 1, 2, 1, large, now); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	if err := db.QueryRow(`SELECT payload FROM decision_snapshots WHERE request_id = 'req-large'`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if len(raw) < 2 || raw[0] != gzipMagic0 || raw[1] != gzipMagic1 {
		t.Fatalf("large payload was not gzip-compressed: %d bytes prefix=%x", len(raw), raw[:min(4, len(raw))])
	}
	if len(raw) >= len(large) {
		t.Fatalf("compressed payload = %d bytes, want < %d", len(raw), len(large))
	}
	snap, err := db.LatestDecisionSnapshot("req-large")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bytes.TrimSpace(snap.Payload), bytes.TrimSpace(large)) {
		t.Fatalf("round-trip payload mismatch: got %d bytes want %d", len(snap.Payload), len(large))
	}

	// Small snapshots stay plain JSON.
	small := []byte(`{"model":"alias"}`)
	if err := db.InsertDecisionSnapshot("req-small", "alias", 1, 2, 1, small, now); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT payload FROM decision_snapshots WHERE request_id = 'req-small'`).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, small) {
		t.Fatalf("small payload changed: %q", raw)
	}

	// Legacy rows written before compression remain readable verbatim.
	legacy := `{"model":"alias","legacy":true}`
	if _, err := db.Exec(`INSERT INTO decision_snapshots (request_id, model, route_id, selected_channel_id, attempt, payload, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		"req-legacy", "alias", 1, 2, 1, legacy, now.Format(time.RFC3339Nano)); err != nil {
		t.Fatal(err)
	}
	snap, err = db.LatestDecisionSnapshot("req-legacy")
	if err != nil {
		t.Fatal(err)
	}
	if string(snap.Payload) != legacy {
		t.Fatalf("legacy payload = %s", snap.Payload)
	}
}

func TestAlertEventPersistence(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	base := time.Date(2026, 12, 16, 1, 2, 3, 0, time.UTC)
	first := &AlertEvent{RuleID: 7, RuleName: "fail rate", Metric: "request_fail_rate", Operator: "gt",
		Value: 0.5, Threshold: 0.2, Level: "warning", Message: "too many failures", FiredAt: base, Delivered: true}
	second := &AlertEvent{RuleID: 8, RuleName: "probe fail", Metric: "channel_error", Operator: "eq",
		Value: 2, Threshold: 1, Level: "error", Message: "probe failures", FiredAt: base.Add(time.Hour), Delivered: false, DeliveryError: "delivery_failed"}
	for _, ev := range []*AlertEvent{first, second} {
		if err := db.InsertAlertEvent(ev); err != nil {
			t.Fatal(err)
		}
		if ev.ID == 0 {
			t.Fatalf("event id not populated: %+v", ev)
		}
	}
	events, err := db.ListAlertEvents(10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("events = %+v, want 2", events)
	}
	if events[0].RuleID != 8 || events[0].Delivered || events[0].DeliveryError != "delivery_failed" {
		t.Fatalf("newest event = %+v", events[0])
	}
	if events[1].RuleID != 7 || !events[1].Delivered || !events[1].FiredAt.Equal(base) {
		t.Fatalf("oldest event = %+v", events[1])
	}
	latest, err := db.LatestAlertEventTimes()
	if err != nil {
		t.Fatal(err)
	}
	if !latest[7].Equal(base) || !latest[8].Equal(base.Add(time.Hour)) {
		t.Fatalf("latest times = %+v", latest)
	}
}

func TestProxyLogModelFilterMatchesUpstreamModel(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	row := &domain.ProxyLog{RequestID: "alias-req", Model: "大肥鱼", UpstreamModel: "deepseek-v4.1-flash-1017", Status: 200}
	if _, err := db.ProxyLog.Insert(row); err != nil {
		t.Fatal(err)
	}
	byUpstream, err := db.ProxyLog.ListFilter(ProxyLogFilter{Model: "deepseek-v4.1-flash-1017", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(byUpstream) != 1 || byUpstream[0].RequestID != "alias-req" {
		t.Fatalf("upstream model filter = %+v", byUpstream)
	}
	byAlias, err := db.ProxyLog.ListFilter(ProxyLogFilter{Model: "大肥鱼", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(byAlias) != 1 || byAlias[0].RequestID != "alias-req" {
		t.Fatalf("alias filter = %+v", byAlias)
	}
}
