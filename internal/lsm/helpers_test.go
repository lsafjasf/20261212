package lsm

import (
	"path/filepath"
	"testing"
)

// testOptions returns small thresholds so tests force flushes, blocks and
// compactions quickly while staying deterministic (background loop off).
func testOptions(dir string) Options {
	opts := DefaultOptions(dir)
	opts.MemtableBytes = 4 << 10
	opts.BlockBytes = 4 << 10
	opts.TargetFileBytes = 16 << 10
	opts.L0Trigger = 2
	opts.CompactionInterval = 0
	return opts
}

func openTestEngine(t *testing.T, dir string) *Engine {
	t.Helper()
	engine, err := Open(testOptions(dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

func keyf(i int) []byte {
	return []byte("key-" + padInt(i))
}

func padInt(i int) string {
	const digits = "0123456789"
	out := make([]byte, 8)
	for p := 7; p >= 0; p-- {
		out[p] = digits[i%10]
		i /= 10
	}
	return string(out)
}

func mustPut(t *testing.T, e *Engine, key, value string) uint64 {
	t.Helper()
	seq, err := e.PutVersion([]byte(key), []byte(value))
	if err != nil {
		t.Fatalf("Put %s: %v", key, err)
	}
	return seq
}

func mustDelete(t *testing.T, e *Engine, key string) uint64 {
	t.Helper()
	seq, err := e.DeleteVersion([]byte(key))
	if err != nil {
		t.Fatalf("Delete %s: %v", key, err)
	}
	return seq
}

func requireValue(t *testing.T, e *Engine, key, want string) {
	t.Helper()
	got, ok, err := e.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	if !ok {
		t.Fatalf("Get %s: not found, want %q", key, want)
	}
	if string(got) != want {
		t.Fatalf("Get %s = %q, want %q", key, got, want)
	}
}

func requireMissing(t *testing.T, e *Engine, key string) {
	t.Helper()
	_, ok, err := e.Get([]byte(key))
	if err != nil {
		t.Fatalf("Get %s: %v", key, err)
	}
	if ok {
		t.Fatalf("Get %s: unexpectedly present", key)
	}
}

func tempDir(t *testing.T) string {
	t.Helper()
	return t.TempDir()
}

func backupPath(t *testing.T, name string) string {
	t.Helper()
	return filepath.Join(t.TempDir(), name)
}
