package wal

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

type corruptingFile struct {
	File
}

func (f *corruptingFile) Write(p []byte) (int, error) {
	corrupted := append([]byte(nil), p...)
	if len(corrupted) > 0 {
		corrupted[0] ^= 0xff
	}
	return f.File.Write(corrupted)
}

type corruptColdTier struct {
	Tier
}

func (t *corruptColdTier) OpenFile(name string, flag int) (File, error) {
	file, err := t.Tier.OpenFile(name, flag)
	if err != nil {
		return nil, err
	}
	return &corruptingFile{File: file}, nil
}

func TestMigrationChecksumFailureKeepsSourceAuthority(t *testing.T) {
	dir := t.TempDir()
	hotInner, err := NewFSTier(DefaultHotTier, filepath.Join(dir, "tiers", DefaultHotTier))
	if err != nil {
		t.Fatal(err)
	}
	coldInner, err := NewFSTier(DefaultColdTier, filepath.Join(dir, "tiers", DefaultColdTier))
	if err != nil {
		t.Fatal(err)
	}
	cold := &corruptColdTier{Tier: coldInner}
	w, err := Open(Config{
		MetaDir:         dir,
		Tiers:           map[string]Tier{DefaultHotTier: hotInner, DefaultColdTier: cold},
		WriteTier:       DefaultHotTier,
		MaxSegmentBytes: 4096,
		SyncEachAppend:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = w.Close() })

	for i := 0; i < 120; i++ {
		if _, err := w.Append([]byte("checksum-fault-record")); err != nil {
			t.Fatal(err)
		}
	}
	targetID := w.Catalog().Segments[0].ID
	_, err = w.MigrateSegment(context.Background(), targetID, DefaultColdTier, MigrationOptions{})
	if !errors.Is(err, ErrMigrationChecksum) {
		t.Fatalf("want ErrMigrationChecksum, got %v", err)
	}
	catalog := w.Catalog()
	_, info := catalog.find(targetID)
	if info == nil {
		t.Fatal("segment disappeared from catalog")
	}
	if info.Tier != DefaultHotTier || info.State != SegmentSealed {
		t.Fatalf("authority moved after failure: tier=%s state=%s", info.Tier, info.State)
	}
	if _, err := hotInner.Stat(info.Name); err != nil {
		t.Fatalf("source segment unreadable: %v", err)
	}
	assertSequentialRecords(t, w, 120, nil)
}
