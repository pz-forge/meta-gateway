package proxy

import (
	"testing"
	"time"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// The account-error cooldown doubles on every repeat (30m, 1h, 2h ... 24h) so a
// dead account stops being re-picked every half hour. The streak used to be an
// in-memory map only, and the proxy restarts on every deploy: a permanently
// dead channel therefore went back to the 30m base window after each restart
// and failed again. Production showed 12 x 403 "banned" from one channel over
// 7h, each in a fresh process, with the penalty never leaving the base window.
func TestAccountErrorCooldownEscalatesAcrossRestarts(t *testing.T) {
	db := openStreakDB(t)
	channelID := newAccountStreakChannel(t, db)

	// First failure in the process that saw it.
	first := &Service{db: db, now: time.Now}
	if got := first.accountErrorPenalty(channelID, true); got != accountErrorCooldown {
		t.Fatalf("first failure cooled %s, want %s", got, accountErrorCooldown)
	}

	// Deploy restarts the proxy: fresh in-memory state, same database.
	second := &Service{db: db, now: time.Now}
	if got := second.accountErrorPenalty(channelID, true); got != 2*accountErrorCooldown {
		t.Fatalf("second failure after restart cooled %s, want %s", got, 2*accountErrorCooldown)
	}
	third := &Service{db: db, now: time.Now}
	if got := third.accountErrorPenalty(channelID, true); got != 4*accountErrorCooldown {
		t.Fatalf("third failure after restart cooled %s, want %s", got, 4*accountErrorCooldown)
	}

	// One real success ends the streak, so a channel that recovers is not
	// parked on a doubled window the next time it hiccups.
	if err := db.Channel.RecordRelaySuccess(channelID); err != nil {
		t.Fatalf("record success: %v", err)
	}
	if got := (&Service{db: db, now: time.Now}).accountErrorPenalty(channelID, true); got != accountErrorCooldown {
		t.Fatalf("failure after success cooled %s, want %s", got, accountErrorCooldown)
	}
}

// Probes and diagnostics share the forward path, so they must not arm a longer
// window for real traffic: a probe that hits a broken account would otherwise
// park the channel for hours while no user request ever failed.
func TestProbeAccountErrorDoesNotArmLongerWindow(t *testing.T) {
	db := openStreakDB(t)
	channelID := newAccountStreakChannel(t, db)

	prober := &Service{db: db, now: time.Now}
	prober.accountErrorPenalty(channelID, false)
	prober.accountErrorPenalty(channelID, false)

	// A fresh process (restart) would have seen nothing in memory, so the
	// persisted streak is the only thing that could have escalated this.
	if got := (&Service{db: db, now: time.Now}).accountErrorPenalty(channelID, true); got != accountErrorCooldown {
		t.Fatalf("real failure after probe errors cooled %s, want %s", got, accountErrorCooldown)
	}
}

func openStreakDB(t *testing.T) *store.DB {
	t.Helper()
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	return db
}

func newAccountStreakChannel(t *testing.T, db *store.DB) int64 {
	t.Helper()
	id, err := db.Channel.Create(&domain.Channel{
		Name: "acct-streak", BaseURL: "https://api.example.com", Weight: 100, Status: domain.StatusEnabled,
		ModelSyncMode: domain.ModelSyncModeAuto,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	return id
}
