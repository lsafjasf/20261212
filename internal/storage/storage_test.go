package storage

import (
	"context"
	"errors"
	"testing"
)

func TestAligned(t *testing.T) {
	cases := []struct {
		off, length int64
		want        bool
	}{
		{0, BlockSize, true},
		{BlockSize, BlockSize * 3, true},
		{512, BlockSize, false},
		{0, 512, false},
		{-1, BlockSize, false},
		{0, 0, true},
	}
	for _, tc := range cases {
		if got := Aligned(tc.off, tc.length); got != tc.want {
			t.Errorf("Aligned(%d,%d)=%v want %v", tc.off, tc.length, got, tc.want)
		}
	}
}

func TestExtentTableRangeAligned(t *testing.T) {
	extents, err := BuildMixedExtents(8*BlockSize, 2, 2)
	if err != nil {
		t.Fatalf("build extents: %v", err)
	}
	table, err := NewExtentTable(extents)
	if err != nil {
		t.Fatalf("new table: %v", err)
	}
	modern := table.extents[0]
	legacy := table.extents[1]

	if !table.RangeAligned(modern.Offset, modern.Length) {
		t.Fatal("modern extent should support the fast path")
	}
	if table.RangeAligned(legacy.Offset, legacy.Length) {
		t.Fatal("legacy extent must reject the fast path")
	}
	if table.RangeAligned(0, 4*BlockSize) {
		t.Fatal("cross-extent range must reject the fast path")
	}
	if table.RangeAligned(512, BlockSize) {
		t.Fatal("unaligned offset must reject the fast path")
	}
}

func TestExtentTableRejectsGaps(t *testing.T) {
	_, err := NewExtentTable([]Extent{
		{Offset: 0, Length: BlockSize, Alignment: BlockSize},
		{Offset: 3 * BlockSize, Length: BlockSize, Alignment: BlockSize},
	})
	if !errors.Is(err, ErrBadLayout) {
		t.Fatalf("expected ErrBadLayout, got %v", err)
	}
}

func TestDeviceReadAndPattern(t *testing.T) {
	device, err := NewDevice(DefaultDeviceConfig(4 * BlockSize))
	if err != nil {
		t.Fatalf("new device: %v", err)
	}
	data, err := device.PhysicalRead(context.Background(), BlockSize, BlockSize, true)
	if err != nil {
		t.Fatalf("physical read: %v", err)
	}
	if !Verify(device.cfg.Seed, BlockSize, data) {
		t.Fatal("returned data does not match deterministic pattern")
	}
	reads, bytes := device.PhysicalCounters()
	if reads != 1 || bytes != BlockSize {
		t.Fatalf("counters = (%d,%d), want (1,%d)", reads, bytes, BlockSize)
	}
	if device.ResidentBytes() != BlockSize {
		t.Fatalf("resident = %d, want %d", device.ResidentBytes(), BlockSize)
	}
}

func TestDeviceRejectsOutOfRange(t *testing.T) {
	device, err := NewDevice(DefaultDeviceConfig(BlockSize))
	if err != nil {
		t.Fatalf("new device: %v", err)
	}
	if _, err := device.PhysicalRead(context.Background(), 0, 2*BlockSize, false); !errors.Is(err, ErrOutOfRange) {
		t.Fatalf("expected ErrOutOfRange, got %v", err)
	}
}

func TestDeviceMemoryBudget(t *testing.T) {
	cfg := DefaultDeviceConfig(4 * BlockSize)
	cfg.MaxResidentBytes = BlockSize
	device, err := NewDevice(cfg)
	if err != nil {
		t.Fatalf("new device: %v", err)
	}
	if _, err := device.PhysicalRead(context.Background(), 0, BlockSize, false); err != nil {
		t.Fatalf("first block: %v", err)
	}
	if _, err := device.PhysicalRead(context.Background(), BlockSize, BlockSize, false); !errors.Is(err, ErrMemoryBudget) {
		t.Fatalf("expected ErrMemoryBudget, got %v", err)
	}
}
