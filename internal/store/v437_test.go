package store_test

import (
	"context"
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
)

// Removing an auto-collected member from an aggregate route is an explicit
// exclusion: discovery and pattern re-apply must not silently add it back;
// saving the pattern again resets that intent.
func TestAggregateAutoSkipSurvivesReconcileUntilPatternResaved(t *testing.T) {
	db := openTestDB(t)
	aggID, routeID := newAutoAggregate(t, db, "dafeiyu", `deepseek-v4`)
	channel := syncModeFixture(t, db, "auto-ch", domain.ModelSyncModeAuto)

	result := reconcile(t, db, channel, "deepseek-v4.1", "glm-5.3")
	if result.AutoAggregateMembers != 1 {
		t.Fatalf("initial auto members = %d, want 1", result.AutoAggregateMembers)
	}
	members, err := db.RouteMember.ListByRoute(routeID)
	if err != nil || len(members) != 1 {
		t.Fatalf("members = %v, %v; want 1", members, err)
	}
	if err := db.RouteMember.Delete(members[0].ID); err != nil {
		t.Fatalf("delete member: %v", err)
	}

	// Next discovery pass keeps the removal.
	result = reconcile(t, db, channel, "deepseek-v4.1", "glm-5.3")
	if result.AutoAggregateMembers != 0 {
		t.Fatalf("reconcile re-added a removed member: %d", result.AutoAggregateMembers)
	}
	if got := aggregateMappings(t, db, routeID); len(got) != 0 {
		t.Fatalf("removed member came back: %v", got)
	}
	added, err := db.ApplyAggregateAutoPattern(context.Background(), aggID)
	if err != nil || added != 0 {
		t.Fatalf("apply after removal = %d, %v; want 0, nil", added, err)
	}

	// Re-saving the pattern (the update path resets tombstones) makes the
	// model eligible again.
	if err := db.ResetAggregateAutoSkips(routeID); err != nil {
		t.Fatalf("reset skips: %v", err)
	}
	added, err = db.ApplyAggregateAutoPattern(context.Background(), aggID)
	if err != nil || added != 1 {
		t.Fatalf("apply after reset = %d, %v; want 1, nil", added, err)
	}
}

// Deleting a whole member group of an aggregate route tombstones every
// model in it, otherwise auto_pattern would repopulate the group immediately.
func TestAggregateMemberGroupDeleteTombstonesAllModels(t *testing.T) {
	db := openTestDB(t)
	_, routeID := newAutoAggregate(t, db, "dafeiyu", `deepseek-v4`)
	channel := syncModeFixture(t, db, "auto-ch", domain.ModelSyncModeAuto)

	reconcile(t, db, channel, "deepseek-v4.1", "deepseek-v4.2")
	removed, err := db.RouteMember.DeleteMemberGroup(routeID, domain.DefaultRouteGroup)
	if err != nil || removed != 2 {
		t.Fatalf("delete group = %d, %v; want 2", removed, err)
	}
	result := reconcile(t, db, channel, "deepseek-v4.1", "deepseek-v4.2")
	if result.AutoAggregateMembers != 0 {
		t.Fatalf("reconcile re-added group members: %d", result.AutoAggregateMembers)
	}
	if got := aggregateMappings(t, db, routeID); len(got) != 0 {
		t.Fatalf("group members came back: %v", got)
	}
}

// A hand-added member whose mapping JSON is spelled differently (spaces or
// extra keys) still forwards the same upstream model; auto-collect must see
// it through json_extract instead of adding a second mapping for it.
func TestAggregateAutoMemberDedupesByRealMapping(t *testing.T) {
	db := openTestDB(t)
	aggID, routeID := newAutoAggregate(t, db, "dafeiyu", "")
	channel := syncModeFixture(t, db, "auto-ch", domain.ModelSyncModeAuto)
	reconcile(t, db, channel, "deepseek-v4.1", "deepseek-v4.2")

	if _, err := db.Exec(`INSERT INTO route_members (route_id, channel_id, priority, weight, enabled, auto, manual_override, mapping_json, group_name)
		VALUES (?, ?, 0, 100, 1, 0, 0, ?, 'default')`,
		routeID, channel, `{"real": "deepseek-v4.1"}`); err != nil {
		t.Fatalf("insert manual member: %v", err)
	}
	if err := db.UpdateAggregate(aggID, "dafeiyu", "", `deepseek-v4`); err != nil {
		t.Fatalf("update aggregate: %v", err)
	}
	added, err := db.ApplyAggregateAutoPattern(context.Background(), aggID)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if added != 1 {
		t.Fatalf("added = %d, want 1 (deepseek-v4.2 only; the spaced JSON duplicate must be recognized)", added)
	}
	if got := aggregateMappings(t, db, routeID); len(got) != 2 {
		t.Fatalf("aggregate mappings = %v, want 2 distinct models", got)
	}
}

// An empty member mapping inherits the route-level mapping; a model already
// served that way must not be auto-added a second time either.
func TestAggregateAutoMemberDedupesRouteMappingFallback(t *testing.T) {
	db := openTestDB(t)
	aggID, routeID := newAutoAggregate(t, db, "dafeiyu", "")
	channel := syncModeFixture(t, db, "auto-ch", domain.ModelSyncModeAuto)
	reconcile(t, db, channel, "deepseek-v4.1")

	if _, err := db.Exec(`UPDATE routes SET mapping_json = ? WHERE id = ?`, `{"real":"deepseek-v4.1"}`, routeID); err != nil {
		t.Fatalf("set route mapping: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO route_members (route_id, channel_id, priority, weight, enabled, auto, manual_override, mapping_json, group_name)
		VALUES (?, ?, 0, 100, 1, 0, 0, '', 'default')`, routeID, channel); err != nil {
		t.Fatalf("insert route-mapped member: %v", err)
	}
	if err := db.UpdateAggregate(aggID, "dafeiyu", "", `deepseek-v4`); err != nil {
		t.Fatalf("update aggregate: %v", err)
	}
	added, err := db.ApplyAggregateAutoPattern(context.Background(), aggID)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if added != 0 {
		t.Fatalf("added = %d, want 0 (member inherits route mapping to the same model)", added)
	}
}
