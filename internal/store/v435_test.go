package store_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// aggregateMappings returns real-name -> channel id for every member of an
// aggregate route that carries an explicit {"real": …} redirect.
func aggregateMappings(t *testing.T, db *store.DB, routeID int64) map[string]int64 {
	t.Helper()
	rows, err := db.Query(`SELECT channel_id, mapping_json FROM route_members WHERE route_id = ?`, routeID)
	if err != nil {
		t.Fatalf("query members: %v", err)
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var channelID int64
		var mappingJSON string
		if err := rows.Scan(&channelID, &mappingJSON); err != nil {
			t.Fatalf("scan member: %v", err)
		}
		var mapping map[string]string
		if err := json.Unmarshal([]byte(mappingJSON), &mapping); err != nil {
			t.Fatalf("mapping %q: %v", mappingJSON, err)
		}
		if mapping["real"] != "" {
			out[mapping["real"]] = channelID
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("rows: %v", err)
	}
	return out
}

// newAutoAggregate creates an aggregate route plus its record with a pattern.
func newAutoAggregate(t *testing.T, db *store.DB, name, pattern string) (int64, int64) {
	t.Helper()
	routeID, _, err := db.CreateRouteWithAutoMatch(&domain.Route{ModelPattern: name, Enabled: true, RoutingMode: domain.RoutingModeAuto}, nil, store.ModelMatchExact)
	if err != nil {
		t.Fatalf("create aggregate route: %v", err)
	}
	aggID, err := db.CreateAggregate(name, routeID, "", pattern)
	if err != nil {
		t.Fatalf("create aggregate: %v", err)
	}
	return aggID, routeID
}

// A newly discovered same-family model joins the aggregate route during the
// discovery reconcile itself; reruns are idempotent and existing members stay.
func TestReconcileAutoAggregateCollectsMatchingModels(t *testing.T) {
	db := openTestDB(t)
	_, routeID := newAutoAggregate(t, db, "dafeiyu", `^(mistral/)?deepseek-v4[-.]1-flash`)
	channel := syncModeFixture(t, db, "gy", domain.ModelSyncModeAuto)

	result := reconcile(t, db, channel,
		"deepseek-v4.1-flash-1017", "glm-5.3", "mistral/deepseek-v4-1-flash-1017")
	if result.AutoAggregateMembers != 2 {
		t.Fatalf("auto aggregate members = %d, want 2", result.AutoAggregateMembers)
	}
	got := aggregateMappings(t, db, routeID)
	if len(got) != 2 || got["deepseek-v4.1-flash-1017"] != channel || got["mistral/deepseek-v4-1-flash-1017"] != channel {
		t.Fatalf("aggregate mappings = %v", got)
	}
	if _, ok := got["glm-5.3"]; ok {
		t.Fatalf("non-matching model joined the aggregate: %v", got)
	}

	// A later snapshot with one more family model adds only that one.
	result = reconcile(t, db, channel,
		"deepseek-v4.1-flash-1017", "mistral/deepseek-v4-1-flash-1017", "deepseek-v4.1-flash", "glm-5.3")
	if result.AutoAggregateMembers != 1 {
		t.Fatalf("second reconcile added = %d, want 1", result.AutoAggregateMembers)
	}
	got = aggregateMappings(t, db, routeID)
	if len(got) != 3 {
		t.Fatalf("aggregate mappings after second sync = %v", got)
	}
	if _, ok := got["deepseek-v4.1-flash"]; !ok {
		t.Fatalf("new family model missing from aggregate: %v", got)
	}

	// The same snapshot again inserts nothing.
	result = reconcile(t, db, channel,
		"deepseek-v4.1-flash-1017", "mistral/deepseek-v4-1-flash-1017", "deepseek-v4.1-flash", "glm-5.3")
	if result.AutoAggregateMembers != 0 {
		t.Fatalf("idempotent reconcile added = %d, want 0", result.AutoAggregateMembers)
	}
	if len(aggregateMappings(t, db, routeID)) != 3 {
		t.Fatalf("idempotent reconcile changed members")
	}
}

// Manual-sync channels keep the snapshot as a candidate list only; discovery on
// them must not push models into aggregates.
func TestReconcileAutoAggregateSkipsManualChannel(t *testing.T) {
	db := openTestDB(t)
	_, routeID := newAutoAggregate(t, db, "dafeiyu", `deepseek`)
	channel := syncModeFixture(t, db, "manual-ch", domain.ModelSyncModeManual)

	result := reconcile(t, db, channel, "deepseek-v4.1-flash-1017")
	if result.AutoAggregateMembers != 0 {
		t.Fatalf("manual channel auto members = %d, want 0", result.AutoAggregateMembers)
	}
	if got := aggregateMappings(t, db, routeID); len(got) != 0 {
		t.Fatalf("manual channel joined the aggregate: %v", got)
	}
}

// Saving a pattern backfills from the current snapshot at once: only enabled
// auto-sync channels count, and a second apply is a no-op.
func TestApplyAggregateAutoPatternUsesCurrentSnapshot(t *testing.T) {
	db := openTestDB(t)
	autoCh := syncModeFixture(t, db, "auto-ch", domain.ModelSyncModeAuto)
	manualCh := syncModeFixture(t, db, "manual-ch", domain.ModelSyncModeManual)
	disabledCh := syncModeFixture(t, db, "disabled-ch", domain.ModelSyncModeAuto)
	reconcile(t, db, autoCh, "mistral/deepseek-v4-1-flash-1017", "glm-5.3")
	reconcile(t, db, manualCh, "deepseek-v4.1-flash-1017")
	reconcile(t, db, disabledCh, "deepseek-v4.1-flash")
	if _, err := db.Exec(`UPDATE channels SET status = 'disabled' WHERE id = ?`, disabledCh); err != nil {
		t.Fatal(err)
	}

	aggID, routeID := newAutoAggregate(t, db, "dafeiyu", `deepseek-v4`)
	added, err := db.ApplyAggregateAutoPattern(context.Background(), aggID)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if added != 1 {
		t.Fatalf("added = %d, want 1 (the enabled auto channel's model)", added)
	}
	got := aggregateMappings(t, db, routeID)
	if len(got) != 1 || got["mistral/deepseek-v4-1-flash-1017"] != autoCh {
		t.Fatalf("aggregate mappings = %v", got)
	}

	again, err := db.ApplyAggregateAutoPattern(context.Background(), aggID)
	if err != nil || again != 0 {
		t.Fatalf("second apply = %d, %v; want 0, nil", again, err)
	}
}

// An aggregate whose route was deleted from the plain route editor has its
// route_id set to NULL (ON DELETE SET NULL). It must be a quiet no-op for both
// an explicit apply and later discovery, not a foreign-key error.
func TestApplyAggregateAutoPatternSkipsOrphanedAggregate(t *testing.T) {
	db := openTestDB(t)
	aggID, routeID := newAutoAggregate(t, db, "dafeiyu", `deepseek`)
	if _, err := db.Exec(`DELETE FROM routes WHERE id = ?`, routeID); err != nil {
		t.Fatal(err)
	}
	if added, err := db.ApplyAggregateAutoPattern(context.Background(), aggID); err != nil || added != 0 {
		t.Fatalf("apply on orphaned aggregate = %d, %v; want 0, nil", added, err)
	}

	channel := syncModeFixture(t, db, "auto-ch", domain.ModelSyncModeAuto)
	result := reconcile(t, db, channel, "deepseek-v4.1")
	if result.AutoAggregateMembers != 0 {
		t.Fatalf("orphaned aggregate collected = %d, want 0", result.AutoAggregateMembers)
	}
}
