package lsm

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWALReplayAndRecoveryFlush(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal-000000000001-100.log")
	wal, err := CreateWAL(walPath, true)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		entry := Entry{
			Key:   []byte(keyString(i, 12)),
			Value: []byte("wal-value"),
			Seq:   uint64(i + 1),
		}
		if err := wal.Append(entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}

	db, err := Open(testConfig(dir))
	if err != nil {
		t.Fatalf("Open recovery: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for i := 0; i < 50; i++ {
		assertValue(t, db, keyString(i, 12), "wal-value")
	}
	if metrics := db.Metrics(); metrics.Segments != 1 {
		t.Fatalf("recovery segments=%d want 1", metrics.Segments)
	}
	if _, err := os.Stat(walPath); !os.IsNotExist(err) {
		t.Fatalf("original WAL still present after recovery: stat err=%v", err)
	}
}

func TestReplayTruncatedTail(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wal-torn.log")
	wal, err := CreateWAL(path, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := wal.Append(Entry{Key: []byte("good"), Value: []byte("v"), Seq: 1}); err != nil {
		t.Fatal(err)
	}
	if err := wal.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, 4, 0, 0) // partial length prefix from a torn append
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	count := 0
	if err := ReplayWAL(path, func(Entry) error { count++; return nil }); err != nil {
		t.Fatalf("torn tail replay: %v", err)
	}
	if count != 1 {
		t.Fatalf("replayed %d complete records want 1", count)
	}
}
