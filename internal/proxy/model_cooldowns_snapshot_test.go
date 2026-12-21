package proxy

import (
	"testing"
	"time"
)

// The admin endpoint relies on ModelCooldowns returning only still-active
// entries (longest remaining first) and dropping expired ones on the way out.
func TestModelCooldownsListsOnlyActiveEntries(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	s := &Service{now: func() time.Time { return now }}
	s.recordModelCooldown(5, "GPT-X", time.Hour)
	s.recordModelCooldown(6, "gpt-y", 10*time.Minute)

	now = now.Add(15 * time.Minute)
	got := s.ModelCooldowns()
	if len(got) != 1 {
		t.Fatalf("active cooldowns = %d, want 1 (%+v)", len(got), got)
	}
	if got[0].MemberID != 5 || got[0].Model != "gpt-x" {
		t.Fatalf("snapshot = %+v, want member 5 model gpt-x", got[0])
	}
	if got[0].RemainingSeconds != 45*60 {
		t.Fatalf("remaining = %d, want %d", got[0].RemainingSeconds, 45*60)
	}
	if _, ok := s.modelCooldowns[memberModel{MemberID: 6, Model: "gpt-y"}]; ok {
		t.Fatal("expired cooldown was not dropped from the map")
	}
	if s.isModelCooling(5, "gpt-x") == false {
		t.Fatal("active cooldown disappeared after snapshot")
	}

	// Once everything expired the snapshot must be empty, not nil.
	now = now.Add(2 * time.Hour)
	got = s.ModelCooldowns()
	if got == nil || len(got) != 0 {
		t.Fatalf("after expiry got %#v, want empty non-nil slice", got)
	}
}

func TestModelCooldownsSortedByRemaining(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	s := &Service{now: func() time.Time { return now }}
	s.recordModelCooldown(9, "short", 5*time.Minute)
	s.recordModelCooldown(2, "long", 30*time.Minute)
	s.recordModelCooldown(4, "mid", 10*time.Minute)

	got := s.ModelCooldowns()
	if len(got) != 3 {
		t.Fatalf("got %d cooldowns, want 3", len(got))
	}
	if got[0].Model != "long" || got[1].Model != "mid" || got[2].Model != "short" {
		t.Fatalf("order = %s,%s,%s want long,mid,short", got[0].Model, got[1].Model, got[2].Model)
	}
}
