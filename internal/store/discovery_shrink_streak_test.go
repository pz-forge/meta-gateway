package store_test

import (
	"path/filepath"
	"testing"

	"github.com/lan/meta-gateway/internal/store"
)

func TestShrinkStreakPersistence(t *testing.T) {
	db, err := store.OpenTest(filepath.Join(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	if got, err := db.DiscoveredModel.ShrinkStreak(7); err != nil || got != 0 {
		t.Fatalf("initial streak=%d err=%v, want 0", got, err)
	}
	if err := db.DiscoveredModel.SetShrinkStreak(7, 1); err != nil {
		t.Fatal(err)
	}
	if got, err := db.DiscoveredModel.ShrinkStreak(7); err != nil || got != 1 {
		t.Fatalf("streak=%d err=%v, want 1", got, err)
	}
	if err := db.DiscoveredModel.SetShrinkStreak(7, 2); err != nil {
		t.Fatal(err)
	}
	if got, err := db.DiscoveredModel.ShrinkStreak(7); err != nil || got != 2 {
		t.Fatalf("upsert streak=%d err=%v, want 2", got, err)
	}
	if err := db.DiscoveredModel.SetShrinkStreak(7, 0); err != nil {
		t.Fatal(err)
	}
	if got, err := db.DiscoveredModel.ShrinkStreak(7); err != nil || got != 0 {
		t.Fatalf("cleared streak=%d err=%v, want 0", got, err)
	}
}
