package store_test

import (
	"testing"

	"github.com/lan/meta-gateway/internal/domain"
	"github.com/lan/meta-gateway/internal/store"
)

// The account-error streak is what makes the cooldown escalate (30m, 1h, 2h
// ... 24h). It has to live on the channel row: the proxy restarts on every
// deploy, and a streak kept only in memory put a permanently dead account back
// on the 30m base window each time.
func TestAccountErrorStreakPersistsOnTheChannel(t *testing.T) {
	db := openTestDB(t)
	channelID := newStreakChannel(t, db)

	for want := 1; want <= 3; want++ {
		got, err := db.Channel.BumpAccountErrorStreak(channelID)
		if err != nil {
			t.Fatalf("bump %d: %v", want, err)
		}
		if got != want {
			t.Fatalf("bump %d: got streak %d", want, got)
		}
	}

	var stored int
	if err := db.QueryRow(`SELECT account_error_streak FROM channels WHERE id = ?`, channelID).Scan(&stored); err != nil {
		t.Fatalf("read column: %v", err)
	}
	if stored != 3 {
		t.Fatalf("column holds %d, want 3", stored)
	}

	// A successful relay clears the streak in the same UPDATE as the failure
	// counter, otherwise one good answer would leave the next failure on 8x.
	if err := db.Channel.RecordRelaySuccess(channelID); err != nil {
		t.Fatalf("record success: %v", err)
	}
	if err := db.QueryRow(`SELECT account_error_streak FROM channels WHERE id = ?`, channelID).Scan(&stored); err != nil {
		t.Fatalf("read column after success: %v", err)
	}
	if stored != 0 {
		t.Fatalf("success left streak at %d, want 0", stored)
	}

	// The admin "clear health" path cannot rely on a success, so it needs the
	// explicit reset; a stale streak would keep doubling behind clean rows.
	if _, err := db.Channel.BumpAccountErrorStreak(channelID); err != nil {
		t.Fatalf("bump before reset: %v", err)
	}
	if err := db.Channel.ResetAccountErrorStreak(channelID); err != nil {
		t.Fatalf("reset: %v", err)
	}
	got, err := db.Channel.BumpAccountErrorStreak(channelID)
	if err != nil {
		t.Fatalf("bump after reset: %v", err)
	}
	if got != 1 {
		t.Fatalf("streak restarted at %d, want 1", got)
	}
}

// An unknown channel must not turn a bookkeeping failure into a panic or a
// misleading "1" that the caller would treat as the first failure of a real
// channel.
func TestAccountErrorStreakIgnoresMissingChannel(t *testing.T) {
	db := openTestDB(t)
	got, err := db.Channel.BumpAccountErrorStreak(424242)
	if err != nil {
		t.Fatalf("bump on missing channel: %v", err)
	}
	if got != 0 {
		t.Fatalf("missing channel reported streak %d, want 0", got)
	}
}

func newStreakChannel(t *testing.T, db *store.DB) int64 {
	t.Helper()
	id, err := db.Channel.Create(&domain.Channel{
		Name: "streak", BaseURL: "https://api.example.com", Weight: 100, Status: domain.StatusEnabled,
		ModelSyncMode: domain.ModelSyncModeAuto,
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}
	return id
}
