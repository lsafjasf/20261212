package lsm

import (
	"errors"
	"fmt"
	"time"
)

var (
	ErrClosed       = errors.New("lsm: engine is closed")
	ErrEmptyKey     = errors.New("lsm: empty key")
	ErrBackupExists = errors.New("lsm: backup directory already contains a manifest")
	ErrBadBackup    = errors.New("lsm: backup manifest is missing or incomplete")
)

// Options configures an LSM engine and its online backup behaviour.
type Options struct {
	Dir string

	// MemtableBytes is the total encoded version payload that may accumulate in
	// the active memtable before it is frozen and flushed.
	MemtableBytes int

	// BlockBytes is the target uncompressed payload size of one SST/export block.
	BlockBytes int

	// TargetFileBytes splits compaction/flush output into several SST files.
	TargetFileBytes int64

	// L0Trigger is the number of L0 files that schedules an L0->L1 compaction.
	L0Trigger int

	// SyncWrites fsyncs every WAL append. Defaults to false (page-cache durable
	// enough for the prototype; set true for crash-durability drills).
	SyncWrites bool

	// CompactionInterval drives the optional background compaction loop. Zero
	// disables the loop; explicit CompactOnce/CompactAll stay available.
	CompactionInterval time.Duration

	// Logger receives one-line background diagnostics. Nil discards them.
	Logger func(string)
}

func DefaultOptions(dir string) Options {
	return Options{
		Dir:                dir,
		MemtableBytes:      8 << 20,
		BlockBytes:         64 << 10,
		TargetFileBytes:    16 << 20,
		L0Trigger:          4,
		CompactionInterval: 25 * time.Millisecond,
	}
}

func (o *Options) normalize() error {
	if o.Dir == "" {
		return errors.New("lsm: empty data directory")
	}
	if o.MemtableBytes <= 0 {
		o.MemtableBytes = 8 << 20
	}
	if o.BlockBytes <= 0 {
		o.BlockBytes = 64 << 10
	}
	if o.TargetFileBytes <= 0 {
		o.TargetFileBytes = 16 << 20
	}
	if o.L0Trigger <= 0 {
		o.L0Trigger = 4
	}
	return nil
}

// Stats is a point-in-time snapshot of engine counters.
type Stats struct {
	Seq                   uint64
	Files                 int
	FilesByLevel          []int
	PhysicalBytes         int64
	LogicalBytes          int64
	Compactions           uint64
	CompactionInputBytes  uint64
	CompactionOutputBytes uint64
	CompactionDuration    time.Duration
	Flushes               uint64
	BackupCount           uint64
	PinnedTables          int
	PinnedBytes           int64
	BackgroundErrors      uint64
	LastBackgroundError   string
}

func (s Stats) CompactionMiBPerSec() float64 {
	if s.CompactionDuration <= 0 || s.CompactionInputBytes == 0 {
		return 0
	}
	return float64(s.CompactionInputBytes) / s.CompactionDuration.Seconds() / (1 << 20)
}

func (s Stats) String() string {
	return fmt.Sprintf("seq=%d files=%d physical=%d logical=%d compactions=%d",
		s.Seq, s.Files, s.PhysicalBytes, s.LogicalBytes, s.Compactions)
}
