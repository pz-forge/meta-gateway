package store

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
)

func TestCompressLegacyDecisionSnapshots(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	route := &domain.Route{ModelPattern: "legacy-model", Enabled: true}
	routeID, err := db.Route.Create(route)
	if err != nil {
		t.Fatal(err)
	}
	// Large plain snapshot simulating rows written before transparent gzip.
	large := []byte(`{"request":"` + strings.Repeat("candidate-channel-detail ", 200) + `"}`)
	createdAt := time.Now().UTC().Format(time.RFC3339Nano)
	if _, err := db.Exec(`INSERT INTO decision_snapshots (route_id, request_id, model, payload, created_at) VALUES (?, ?, ?, ?, ?)`,
		routeID, "legacy-req", "legacy-model", large, createdAt); err != nil {
		t.Fatal(err)
	}
	// A small payload below the compression threshold must be left untouched.
	small := []byte(`{"ok":true}`)
	if _, err := db.Exec(`INSERT INTO decision_snapshots (route_id, request_id, model, payload, created_at) VALUES (?, ?, ?, ?, ?)`,
		routeID, "small-req", "legacy-model", small, createdAt); err != nil {
		t.Fatal(err)
	}

	n, err := db.CompressLegacyDecisionSnapshots()
	if err != nil {
		t.Fatalf("compress: %v", err)
	}
	if n != 1 {
		t.Fatalf("compressed = %d, want 1", n)
	}
	var stored []byte
	if err := db.QueryRow(`SELECT payload FROM decision_snapshots WHERE request_id = 'legacy-req'`).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if len(stored) >= len(large) || stored[0] != gzipMagic0 || stored[1] != gzipMagic1 {
		t.Fatalf("stored payload not gzip-compressed: len=%d original=%d", len(stored), len(large))
	}
	snap, err := db.LatestDecisionSnapshot("legacy-req")
	if err != nil {
		t.Fatalf("latest snapshot: %v", err)
	}
	if snap == nil || !bytes.Equal(snap.Payload, large) {
		t.Fatalf("roundtrip payload mismatch")
	}
	var smallStored []byte
	if err := db.QueryRow(`SELECT payload FROM decision_snapshots WHERE request_id = 'small-req'`).Scan(&smallStored); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(smallStored, small) {
		t.Fatalf("small payload changed: %q", smallStored)
	}
	// Idempotent: a second pass finds nothing left to compress.
	if n, err := db.CompressLegacyDecisionSnapshots(); err != nil || n != 0 {
		t.Fatalf("second pass = %d, %v; want 0, nil", n, err)
	}

	// The GC pass compresses legacy rows before its VACUUM decision and reports
	// the count.
	legacy2 := []byte(`{"request":"` + strings.Repeat("legacy-again ", 200) + `"}`)
	if _, err := db.Exec(`INSERT INTO decision_snapshots (route_id, request_id, model, payload, created_at) VALUES (?, ?, ?, ?, ?)`,
		routeID, "legacy-req-2", "legacy-model", legacy2, createdAt); err != nil {
		t.Fatal(err)
	}
	res, err := db.GC()
	if err != nil {
		t.Fatalf("gc: %v", err)
	}
	if res.DecisionSnapsCompressed != 1 {
		t.Fatalf("gc compressed = %d, want 1 (res=%+v)", res.DecisionSnapsCompressed, res)
	}
}

func TestBackfillSettlesZeroTokenUnpriced(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`INSERT INTO usage_records
		(request_id, model, path, prompt_tokens, completion_tokens, total_tokens, status, billing_status)
		VALUES ('zero-1', 'unknown-model-zzz', 'chat/completions', 0, 0, 0, 200, 'unpriced')`); err != nil {
		t.Fatal(err)
	}
	res, err := db.BackfillCatalogEstimates(7)
	if err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if res.ZeroToken != 1 {
		t.Fatalf("zero_token = %d, want 1 (res=%+v)", res.ZeroToken, res)
	}
	var status, evidence string
	var cost float64
	if err := db.QueryRow(`SELECT billing_status, cost, billing_evidence FROM usage_records WHERE request_id = 'zero-1'`).
		Scan(&status, &cost, &evidence); err != nil {
		t.Fatal(err)
	}
	if status != "settled" || cost != 0 || !strings.Contains(evidence, `"zero_tokens":true`) {
		t.Fatalf("zero-1 status=%s cost=%v evidence=%s", status, cost, evidence)
	}
	// Idempotent: settled rows are no longer unpriced.
	res, err = db.BackfillCatalogEstimates(7)
	if err != nil {
		t.Fatalf("second backfill: %v", err)
	}
	if res.ZeroToken != 0 {
		t.Fatalf("second zero_token = %d, want 0", res.ZeroToken)
	}
}

func TestHealthSummariesIgnoreChannelDisabled(t *testing.T) {
	db, err := OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	now := time.Now().UTC()
	if err := db.HealthHistory.Append(1, "probe", true, 100, "", now); err != nil {
		t.Fatal(err)
	}
	if err := db.HealthHistory.Append(1, "probe", false, 0, "channel_disabled", now); err != nil {
		t.Fatal(err)
	}
	if err := db.HealthHistory.Append(1, "probe", false, 0, "channel_not_found", now); err != nil {
		t.Fatal(err)
	}
	summaries, err := db.HealthHistory.Summaries(now.Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(summaries) != 1 {
		t.Fatalf("summaries = %+v, want 1", summaries)
	}
	if summaries[0].Total != 1 || summaries[0].OK != 1 {
		t.Fatalf("summary = %+v, want total=1 ok=1 (config-state verdicts excluded)", summaries[0])
	}
}
