package proxy

import (
	"testing"
	"time"
)

func newSlowStreakTestService() (*Service, *time.Time) {
	cur := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	s := &Service{now: func() time.Time { return cur }}
	return s, &cur
}

// Production member 1370 alternates 180s transport timeouts with normal 200s
// (14:13, 14:16, 14:20, 14:23 UTC). A success in between must not reset the
// slow-timeout streak, otherwise every timeout restarts at the base cooldown
// and the same member is re-hit.
func TestSlowTransportStreakSurvivesSuccessInsideWindow(t *testing.T) {
	s, cur := newSlowStreakTestService()
	base := 30 * time.Second

	if got := s.slowTransportPenalty(7, base); got != base {
		t.Fatalf("first hit penalty = %v, want %v", got, base)
	}
	s.observeSlowTransportFailure(7)

	// A healthy request one minute later relaxes nothing: the streak is
	// still inside slowTimeoutFailureWindow.
	*cur = cur.Add(time.Minute)
	s.relaxSlowTransportStreak(7)
	if got := s.slowTransportPenalty(7, base); got != 2*base {
		t.Fatalf("penalty after interleaved success = %v, want %v", got, 2*base)
	}
	s.observeSlowTransportFailure(7)

	// Second interleaved success, second slow failure: still escalating.
	*cur = cur.Add(90 * time.Second)
	s.relaxSlowTransportStreak(7)
	if got := s.slowTransportPenalty(7, base); got != 4*base {
		t.Fatalf("penalty after second interleaved success = %v, want %v", got, 4*base)
	}

	// Once the streak is older than slowTimeoutFailureWindow a success drops
	// it and the next slow failure starts at base again.
	*cur = cur.Add(slowTimeoutFailureWindow + time.Second)
	s.relaxSlowTransportStreak(7)
	if got := s.slowTransportPenalty(7, base); got != base {
		t.Fatalf("stale streak penalty = %v, want %v", got, base)
	}
}

func TestSlowTransportStreakExpiresWithoutSuccess(t *testing.T) {
	s, cur := newSlowStreakTestService()
	base := 30 * time.Second

	s.observeSlowTransportFailure(7)
	s.observeSlowTransportFailure(7)
	if got := s.slowTransportPenalty(7, base); got != 4*base {
		t.Fatalf("penalty with two prior fails = %v, want %v", got, 4*base)
	}
	// No success, but the last timeout is older than the window: the streak
	// starts over instead of keeping the old multiplier.
	*cur = cur.Add(slowTimeoutFailureWindow + time.Second)
	if got := s.slowTransportPenalty(7, base); got != base {
		t.Fatalf("penalty after window = %v, want %v", got, base)
	}
	s.observeSlowTransportFailure(7)
	if got := s.slowTransportPenalty(7, base); got != 2*base {
		t.Fatalf("penalty after restarted streak = %v, want %v", got, 2*base)
	}
}

// Production member 1367 answers 200s between ~125s 524s
// (21:08/21:11/21:15 UTC). Same shape as the slow-transport case: the success
// must not hand the next request the base cooldown again.
func TestGatewayTimeoutStreakSurvivesSuccessInsideWindow(t *testing.T) {
	s, cur := newSlowStreakTestService()
	base := 30 * time.Second

	s.observeGatewayTimeoutFailure(1367)

	*cur = cur.Add(3 * time.Minute)
	s.relaxGatewayTimeoutStreak(1367)
	if got := s.slowGatewayTimeoutPenalty(1367, base); got != 2*base {
		t.Fatalf("penalty after interleaved success = %v, want %v", got, 2*base)
	}
	s.observeGatewayTimeoutFailure(1367)

	*cur = cur.Add(4 * time.Minute)
	s.relaxGatewayTimeoutStreak(1367)
	if got := s.slowGatewayTimeoutPenalty(1367, base); got != 4*base {
		t.Fatalf("penalty after second interleaved success = %v, want %v", got, 4*base)
	}

	*cur = cur.Add(slowTimeoutFailureWindow + time.Second)
	s.relaxGatewayTimeoutStreak(1367)
	if got := s.slowGatewayTimeoutPenalty(1367, base); got != base {
		t.Fatalf("stale gateway timeout penalty = %v, want %v", got, base)
	}
}

func TestSlowStreaksClearedByOperatorReset(t *testing.T) {
	s, cur := newSlowStreakTestService()
	base := 30 * time.Second

	s.observeSlowTransportFailure(7)
	s.observeSlowTransportFailure(7)
	s.observeGatewayTimeoutFailure(7)
	s.observeGatewayTimeoutFailure(7)

	s.ClearMemberRuntime(7, 0, false)
	// ClearMemberRuntime does not touch s.now; the clock is only moved to be
	// sure a reset is not silently relying on window expiry.
	*cur = cur.Add(time.Second)
	if got := s.slowTransportPenalty(7, base); got != base {
		t.Fatalf("slow transport penalty after reset = %v, want %v", got, base)
	}
	if got := s.slowGatewayTimeoutPenalty(7, base); got != base {
		t.Fatalf("gateway timeout penalty after reset = %v, want %v", got, base)
	}
}

// Sweeping keeps the maps from growing with member IDs that only failed once
// and never come back.
func TestSlowStreakPruneSweepsStaleMembers(t *testing.T) {
	s, cur := newSlowStreakTestService()
	base := 30 * time.Second

	for id := int64(1); id <= 300; id++ {
		s.observeSlowTransportFailure(id)
		s.observeGatewayTimeoutFailure(id)
	}
	*cur = cur.Add(slowTimeoutFailureWindow + time.Second)
	// Reading one member prunes its stale entry and sweeps the rest.
	if got := s.slowTransportPenalty(1, base); got != base {
		t.Fatalf("stale penalty = %v, want %v", got, base)
	}
	if got := s.slowGatewayTimeoutPenalty(1, base); got != base {
		t.Fatalf("stale gateway penalty = %v, want %v", got, base)
	}
	s.transportMu.Lock()
	left := len(s.slowTransportLast)
	s.transportMu.Unlock()
	if left != 0 {
		t.Fatalf("slowTransportLast left %d stale entries after sweep, want 0", left)
	}
	s.gatewayTimeoutMu.Lock()
	leftGW := len(s.gatewayTimeoutLast)
	s.gatewayTimeoutMu.Unlock()
	if leftGW != 0 {
		t.Fatalf("gatewayTimeoutLast left %d stale entries after sweep, want 0", leftGW)
	}
}

// A zero base cooldown stays a no-op and must not record a streak.
func TestSlowTimeoutPenaltyZeroBaseIsNoop(t *testing.T) {
	s, _ := newSlowStreakTestService()
	s.observeSlowTransportFailure(7)
	s.observeGatewayTimeoutFailure(7)
	if got := s.slowTransportPenalty(7, 0); got != 0 {
		t.Fatalf("slow transport penalty with zero base = %v, want 0", got)
	}
	if got := s.slowGatewayTimeoutPenalty(7, 0); got != 0 {
		t.Fatalf("gateway timeout penalty with zero base = %v, want 0", got)
	}
}
