package backup

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lan/meta-gateway/internal/store"
)

func TestNewFromConfigWiresBudget(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	svc := NewFromConfig(db, t.TempDir(), 10, 512)
	if svc.maxTotalBytes != 512*1024*1024 {
		t.Fatalf("maxTotalBytes = %d, want 512 MiB", svc.maxTotalBytes)
	}
	if svc2 := NewFromConfig(db, t.TempDir(), 0, 0); svc2.maxTotalBytes != 0 {
		t.Fatalf("maxTotalBytes with 0 MiB = %d, want 0", svc2.maxTotalBytes)
	}
}

func TestBackupTotalBudgetPrunesOldest(t *testing.T) {
	db, err := store.OpenTest(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	backupDir := filepath.Join(t.TempDir(), "backups")

	// First backup reveals the nominal file size for this (near empty) DB.
	probe := NewWithRetention(db, backupDir, 10)
	first, err := probe.Create(t.Context())
	if err != nil {
		t.Fatalf("first backup: %v", err)
	}
	budget := first.SizeBytes*5/2 + 1

	budgetService := NewWithLimits(db, backupDir, 10, budget)
	second, err := budgetService.Create(t.Context())
	if err != nil {
		t.Fatalf("second backup: %v", err)
	}
	third, err := budgetService.Create(t.Context())
	if err != nil {
		t.Fatalf("third backup: %v", err)
	}

	entries, err := os.ReadDir(backupDir)
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	names := map[string]bool{}
	for _, entry := range entries {
		name := entry.Name()
		if filepath.Ext(name) != ".db" {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			t.Fatal(err)
		}
		total += info.Size()
		names[name] = true
	}
	if total > budget {
		t.Fatalf("backup dir total = %d bytes, budget = %d", total, budget)
	}
	if len(names) < 1 || len(names) > 2 {
		t.Fatalf("backup files = %v, want the newest 1-2 kept", names)
	}
	if !names[third.Name] || !names[second.Name] {
		t.Fatalf("newest backups missing: files=%v second=%s third=%s", names, second.Name, third.Name)
	}
	if names[first.Name] {
		t.Fatalf("oldest backup %s survived a budget eviction (files=%v)", first.Name, names)
	}
}
