package proxy

import (
	"testing"
	"time"
)

// The escalation comment promises that probes and diagnostics "must not arm a
// longer window for real traffic". The database was guarded (persist=false never
// wrote the channel row) but the in-memory streak was not: every probe failure
// still bumped accountFails[channel], so two probe failures in one process were
// enough to make the next real failure compute a streak of 3 and park the channel
// for 2h instead of the 30m base.
//
// There is no restart between a probe and the next real request in production,
// which is why the older test - it checked the real failure in a fresh Service -
// could not see it.
func TestProbeFailuresDoNotEscalateRealFailureWindow(t *testing.T) {
	db := openStreakDB(t)
	channelID := newAccountStreakChannel(t, db)

	svc := &Service{db: db, now: time.Now}
	for i := 0; i < 3; i++ {
		if got := svc.applyAccountErrorWindow(channelID, false, 0); got != 0 {
			t.Fatalf("probe %d returned %s, want the current penalty untouched", i+1, got)
		}
	}
	if got := svc.applyAccountErrorWindow(channelID, true, 0); got != accountErrorCooldown {
		t.Fatalf("real failure cooled %s, want %s", got, accountErrorCooldown)
	}
	// And the second real failure still escalates on its own merit.
	if got := svc.applyAccountErrorWindow(channelID, true, 0); got != 2*accountErrorCooldown {
		t.Fatalf("second real failure cooled %s, want %s", got, 2*accountErrorCooldown)
	}
}

// A probe must keep the penalty it already had (a Retry-After hint, say) instead
// of having the account window silently applied over it.
func TestProbeKeepsCurrentPenalty(t *testing.T) {
	svc := &Service{now: time.Now}
	if got := svc.applyAccountErrorWindow(0, false, 90*time.Second); got != 90*time.Second {
		t.Fatalf("probe penalty = %s, want 1m30s", got)
	}
}
