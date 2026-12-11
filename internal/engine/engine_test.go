package engine

import (
	"context"
	"errors"
	"testing"

	"fallbackread/internal/storage"
)

const testVolume = 8 * storage.BlockSize

func newTestEngine(t *testing.T) *Engine {
	t.Helper()
	extents, err := storage.BuildMixedExtents(testVolume, 2, 2)
	if err != nil {
		t.Fatalf("build extents: %v", err)
	}
	table, err := storage.NewExtentTable(extents)
	if err != nil {
		t.Fatalf("new table: %v", err)
	}
	device, err := storage.NewDevice(storage.DefaultDeviceConfig(testVolume))
	if err != nil {
		t.Fatalf("new device: %v", err)
	}
	return New(Config{Device: device, Table: table})
}

func TestModeSwitchAtomic(t *testing.T) {
	eng := newTestEngine(t)
	if eng.Mode() != ModeAligned {
		t.Fatalf("initial mode = %s, want %s", eng.Mode(), ModeAligned)
	}
	if err := eng.SetMode(ModeDirect); err != nil {
		t.Fatalf("set direct: %v", err)
	}
	if eng.Mode() != ModeDirect {
		t.Fatalf("mode = %s, want direct", eng.Mode())
	}
	if err := eng.SetMode("bogus"); !errors.Is(err, ErrUnknownMode) {
		t.Fatalf("expected ErrUnknownMode, got %v", err)
	}
	if eng.Snapshot().ModeSwitches != 1 {
		t.Fatalf("switches = %d, want 1", eng.Snapshot().ModeSwitches)
	}
}

func TestOnlineReadLegacyDoesNotSwitchMode(t *testing.T) {
	eng := newTestEngine(t)
	legacyOff := int64(2 * storage.BlockSize)
	data, err := eng.ReadOnline(context.Background(), legacyOff, storage.BlockSize)
	if err != nil {
		t.Fatalf("online read: %v", err)
	}
	if !storage.Verify(0x51A17, legacyOff, data) {
		t.Fatal("legacy online read returned wrong content")
	}
	if eng.Mode() != ModeAligned {
		t.Fatal("online reads must not change the global mode")
	}
	stats := eng.Snapshot()
	if stats.UnsupportedEvents == 0 || stats.DirectReads == 0 {
		t.Fatalf("expected direct fallback counters, got %+v", stats)
	}
}

func TestOnlineReadModernUsesFastPath(t *testing.T) {
	eng := newTestEngine(t)
	data, err := eng.ReadOnline(context.Background(), 0, 2*storage.BlockSize)
	if err != nil {
		t.Fatalf("online read: %v", err)
	}
	if !storage.Verify(0x51A17, 0, data) {
		t.Fatal("modern online read returned wrong content")
	}
	if eng.Snapshot().FastPathReads != 1 {
		t.Fatalf("fast path reads = %d, want 1", eng.Snapshot().FastPathReads)
	}
}

func TestScanFallbackCompletesWithZeroRereads(t *testing.T) {
	eng := newTestEngine(t)
	scanner, err := eng.NewScan(context.Background(), ScanOptions{
		Offset: 0,
		Length: testVolume,
		Chunk:  2 * storage.BlockSize,
	})
	if err != nil {
		t.Fatalf("new scan: %v", err)
	}

	var chunks int
	var seen int64
	for {
		result, err := scanner.Next()
		if errors.Is(err, ScanEOF) {
			break
		}
		if err != nil {
			t.Fatalf("scan step: %v", err)
		}
		if !storage.Verify(0x51A17, result.Offset, result.Data) {
			t.Fatalf("content mismatch at %d", result.Offset)
		}
		seen += int64(len(result.Data))
		chunks++
	}

	if chunks != testVolume/(2*storage.BlockSize) {
		t.Fatalf("chunks = %d, want %d", chunks, testVolume/(2*storage.BlockSize))
	}
	if seen != testVolume {
		t.Fatalf("scanned bytes = %d, want %d", seen, testVolume)
	}
	if !scanner.FallbackSwitched || scanner.UnsupportedHits == 0 {
		t.Fatal("scan should have switched to direct fallback on a legacy extent")
	}
	if eng.Mode() != ModeDirect {
		t.Fatal("engine should remain in direct mode after fallback")
	}
	stats := eng.Snapshot()
	if stats.DuplicateRereads != 0 {
		t.Fatalf("duplicate rereads = %d, want 0", stats.DuplicateRereads)
	}
	_, physicalBytes := eng.PhysicalCounters()
	if physicalBytes != uint64(testVolume) {
		t.Fatalf("physical bytes = %d, want %d (no duplicates)", physicalBytes, testVolume)
	}
}

func TestScanRejectsBadRange(t *testing.T) {
	eng := newTestEngine(t)
	if _, err := eng.NewScan(context.Background(), ScanOptions{
		Offset: 0,
		Length: testVolume + storage.BlockSize,
	}); !errors.Is(err, storage.ErrOutOfRange) {
		t.Fatalf("expected ErrOutOfRange, got %v", err)
	}
}
