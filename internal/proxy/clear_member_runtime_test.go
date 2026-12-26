package proxy

import (
	"testing"
	"time"
)

// Clearing a member's health must also drop the in-memory streaks that mirror
// its DB health row. Before this fix only the DB rows were cleared, so the next
// account_error jumped straight back to the doubled penalty, a transport
// failure lost its first-failure exemption, and a model-scoped cooldown kept the
// member parked until it expired on its own.
func TestClearMemberRuntimeDropsStreaksAndCooldowns(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	s := &Service{now: func() time.Time { return now }}

	s.observeTransportFailure(5)
	if got := s.transportPenalty(5, time.Minute); got != time.Minute {
		t.Fatalf("transportPenalty before clear = %v, want 1m", got)
	}
	if got := s.accountErrorPenalty(7, false); got != accountErrorCooldown {
		t.Fatalf("first account penalty = %v, want %v", got, accountErrorCooldown)
	}
	if got := s.accountErrorPenalty(7, false); got != 2*accountErrorCooldown {
		t.Fatalf("second account penalty = %v, want %v", got, 2*accountErrorCooldown)
	}
	s.recordModelCooldown(5, "gpt-x", time.Hour)
	s.recordModelCooldown(6, "gpt-x", time.Hour)

	s.ClearMemberRuntime(5, 7, true)

	if got := s.transportPenalty(5, time.Minute); got != 0 {
		t.Fatalf("transportPenalty after clear = %v, want 0 (first failure exempt)", got)
	}
	if s.isModelCooling(5, "gpt-x") {
		t.Fatal("member 5 still cooling for gpt-x after clear")
	}
	if !s.isModelCooling(6, "gpt-x") {
		t.Fatal("clearing member 5 must not release member 6")
	}
	if got := s.accountErrorPenalty(7, false); got != accountErrorCooldown {
		t.Fatalf("account penalty after clear = %v, want base %v", got, accountErrorCooldown)
	}
}

// A plain (non account_error) clear must not release the channel-wide
// account-error streak that belongs to the channel's other failures.
func TestClearMemberRuntimeKeepsChannelAccountStreakForPlainClear(t *testing.T) {
	now := time.Date(2026, 12, 21, 12, 0, 0, 0, time.UTC)
	s := &Service{now: func() time.Time { return now }}
	s.accountErrorPenalty(7, false)
	s.accountErrorPenalty(7, false) // streak 2

	s.ClearMemberRuntime(9, 7, false)

	if got := s.accountErrorPenalty(7, false); got != 4*accountErrorCooldown {
		t.Fatalf("account penalty after plain clear = %v, want %v", got, 4*accountErrorCooldown)
	}
}
