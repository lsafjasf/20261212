package wal

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

type countingTier struct {
	inner Tier
	mu    sync.Mutex
	opens map[string]int
}

func newCountingTier(inner Tier) *countingTier {
	return &countingTier{inner: inner, opens: map[string]int{}}
}

func (t *countingTier) Name() string { return t.inner.Name() }

func (t *countingTier) OpenFile(name string, flag int) (File, error) {
	file, err := t.inner.OpenFile(name, flag)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	t.opens[name]++
	t.mu.Unlock()
	return file, nil
}

func (t *countingTier) Stat(name string) (os.FileInfo, error) { return t.inner.Stat(name) }
func (t *countingTier) Rename(oldName, newName string) error  { return t.inner.Rename(oldName, newName) }
func (t *countingTier) Remove(name string) error              { return t.inner.Remove(name) }
func (t *countingTier) SyncDirectory() error                  { return t.inner.SyncDirectory() }

func (t *countingTier) openCount(name string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.opens[name]
}

func (t *countingTier) resetCounts() {
	t.mu.Lock()
	t.opens = map[string]int{}
	t.mu.Unlock()
}

func newCountingWAL(t *testing.T) (*WAL, *countingTier, *countingTier, string) {
	t.Helper()
	dir := t.TempDir()
	hotInner, err := NewFSTier(DefaultHotTier, filepath.Join(dir, "tiers", DefaultHotTier))
	if err != nil {
		t.Fatal(err)
	}
	coldInner, err := NewFSTier(DefaultColdTier, filepath.Join(dir, "tiers", DefaultColdTier))
	if err != nil {
		t.Fatal(err)
	}
	hot := newCountingTier(hotInner)
	cold := newCountingTier(coldInner)
	cfg := Config{
		MetaDir:         dir,
		Tiers:           map[string]Tier{DefaultHotTier: hot, DefaultColdTier: cold},
		WriteTier:       DefaultHotTier,
		MaxSegmentBytes: 4096,
		SyncEachAppend:  true,
	}
	w, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })
	return w, hot, cold, dir
}

func TestMigrationReadPathOpensEachSegmentOnce(t *testing.T) {
	w, hot, cold, _ := newCountingWAL(t)
	for i := 0; i < 220; i++ {
		if _, err := w.Append([]byte("migration-read-audit-record")); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Rotate(); err != nil {
		t.Fatal(err)
	}
	summary, err := w.MigrateAll(context.Background(), DefaultColdTier, MigrationOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if summary.Segments < 4 {
		t.Fatalf("migrated segments=%d", summary.Segments)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	catalog := w.Catalog()
	hot.resetCounts()
	cold.resetCounts()
	audit, err := w.ScanRecords(nil)
	if err != nil {
		t.Fatalf("ScanRecords after migration: %v", err)
	}
	if audit.DuplicateSegmentReads != 0 || audit.SegmentReads != len(catalog.Segments) {
		t.Fatalf("audit=%+v catalog=%d", audit, len(catalog.Segments))
	}
	for _, info := range catalog.Segments {
		authoritative := hot
		other := cold
		if info.Tier == DefaultColdTier {
			authoritative, other = cold, hot
		}
		if got := authoritative.openCount(info.Name); got != 1 {
			t.Errorf("segment %s on %s opened %d times, want 1", info.Name, info.Tier, got)
		}
		if got := other.openCount(info.Name); got != 0 {
			t.Errorf("segment %s also opened on non-authoritative tier %s (%d times)",
				info.Name, other.Name(), got)
		}
	}
}

func TestOpenReconcilesInterruptedMigration(t *testing.T) {
	t.Run("incomplete temp rolls back to source", func(t *testing.T) {
		dir := t.TempDir()
		w, err := OpenLocal(dir, 4096, true)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 120; i++ {
			if _, err := w.Append([]byte("crash-recovery-record")); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		manifest, err := LoadManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		info := manifest.Segments[0]
		tempName := info.Name + ".crash-tmp"
		coldRoot := filepath.Join(dir, "tiers", DefaultColdTier)
		if err := os.MkdirAll(coldRoot, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(coldRoot, tempName), []byte("partial"), 0o644); err != nil {
			t.Fatal(err)
		}
		manifest.Segments[0].State = SegmentMigrating
		manifest.Segments[0].SourceTier = DefaultHotTier
		manifest.Segments[0].TargetTier = DefaultColdTier
		manifest.Segments[0].TempName = tempName
		if err := SaveManifest(dir, manifest); err != nil {
			t.Fatal(err)
		}

		reopened, err := OpenLocal(dir, 4096, true)
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		got := reopened.Catalog().Segments[0]
		if got.State != SegmentSealed || got.Tier != DefaultHotTier {
			t.Fatalf("reconciled location=%s state=%s", got.Tier, got.State)
		}
		if _, err := os.Stat(filepath.Join(coldRoot, tempName)); !os.IsNotExist(err) {
			t.Fatalf("temp file not removed: %v", err)
		}
		assertSequentialRecords(t, reopened, 120, nil)
	})

	t.Run("complete destination commits catalog", func(t *testing.T) {
		dir := t.TempDir()
		w, err := OpenLocal(dir, 4096, true)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 80; i++ {
			if _, err := w.Append([]byte("completed-crash-copy")); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		manifest, err := LoadManifest(dir)
		if err != nil {
			t.Fatal(err)
		}
		info := manifest.Segments[0]
		src := filepath.Join(dir, "tiers", DefaultHotTier, info.Name)
		dstDir := filepath.Join(dir, "tiers", DefaultColdTier)
		if err := os.MkdirAll(dstDir, 0o755); err != nil {
			t.Fatal(err)
		}
		dst := filepath.Join(dstDir, info.Name)
		if data, err := os.ReadFile(src); err != nil {
			t.Fatal(err)
		} else if err := os.WriteFile(dst, data, 0o644); err != nil {
			t.Fatal(err)
		}
		manifest.Segments[0].State = SegmentMigrating
		manifest.Segments[0].SourceTier = DefaultHotTier
		manifest.Segments[0].TargetTier = DefaultColdTier
		manifest.Segments[0].TempName = info.Name + ".missing-tmp"
		if err := SaveManifest(dir, manifest); err != nil {
			t.Fatal(err)
		}

		reopened, err := OpenLocal(dir, 4096, true)
		if err != nil {
			t.Fatal(err)
		}
		defer reopened.Close()
		got := reopened.Catalog().Segments[0]
		if got.State != SegmentMigrated || got.Tier != DefaultColdTier {
			t.Fatalf("commit after recovery location=%s state=%s", got.Tier, got.State)
		}
		assertSequentialRecords(t, reopened, 80, nil)
	})
}
