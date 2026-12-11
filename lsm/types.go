package lsm

import (
	"errors"
	"time"
)

var (
	// ErrNotFound is returned when no live version contains the key.
	ErrNotFound = errors.New("lsm: key not found")
	// ErrClosed is returned after the database has been closed.
	ErrClosed = errors.New("lsm: database closed")
	// ErrOutOfOrder is returned when an ordered source is not sorted by key.
	ErrOutOfOrder = errors.New("lsm: ordered source keys are not strictly non-decreasing")
	// ErrDuplicateKey is returned when a strict ordered source contains duplicate keys.
	ErrDuplicateKey = errors.New("lsm: duplicate key in ordered source")
	// ErrInvalidSegment is returned when a segment fails header, footer or checksum validation.
	ErrInvalidSegment = errors.New("lsm: invalid segment")
	// ErrSourceClosed is returned by a source after it has been closed.
	ErrSourceClosed = errors.New("lsm: ordered source closed")
)

// Record is one logical row from an external ordered source. Sequence numbers
// are assigned by the engine when an ingest batch is published.
type Record struct {
	Key       []byte
	Value     []byte
	Tombstone bool
}

// Entry is the internal versioned record stored in memtables and segments.
type Entry struct {
	Key       []byte
	Value     []byte
	Seq       uint64
	Tombstone bool
}

func (e Entry) clone() Entry {
	cp := e
	if e.Key != nil {
		cp.Key = append([]byte(nil), e.Key...)
	}
	if e.Value != nil {
		cp.Value = append([]byte(nil), e.Value...)
	}
	return cp
}

// Source supplies an externally prepared ordered stream. io.EOF marks the end.
type Source interface {
	Next() (Record, error)
	Close() error
}

// Config controls engine resource and background behavior.
type Config struct {
	Dir                string
	IndexInterval      int
	MemTableMaxBytes   int64
	FlushWorkerCount   int
	CompactionInterval time.Duration
	CompactSegments    int
	SyncWAL            bool
	EnableBackground   bool
	ManifestFileSync   bool
}

// DefaultConfig returns a balanced local-disk configuration.
func DefaultConfig(dir string) Config {
	return Config{
		Dir:                dir,
		IndexInterval:      32,
		MemTableMaxBytes:   16 << 20,
		FlushWorkerCount:   1,
		CompactionInterval: 250 * time.Millisecond,
		CompactSegments:    8,
		SyncWAL:            true,
		EnableBackground:   true,
		ManifestFileSync:   true,
	}
}

// IngestOptions configures one online ordered-segment ingestion.
type IngestOptions struct {
	// ID is the idempotency key. A retry with the same ID returns the
	// original segment instead of publishing a second visible copy.
	ID string
	// CoalesceDuplicates keeps the last adjacent record for duplicate keys.
	CoalesceDuplicates bool
	// IndexInterval overrides Config.IndexInterval when positive.
	IndexInterval int
}

// IngestResult describes the published segment.
type IngestResult struct {
	ID           string
	SegmentID    uint64
	Seq          uint64
	Keys         int
	LogicalBytes int64
	SegmentBytes int64
	Reused       bool
	Elapsed      time.Duration
}

// LatencySample is a concise benchmark result.
type LatencySample struct {
	Count int
	P50   time.Duration
	P95   time.Duration
	P99   time.Duration
	Max   time.Duration
}

// Metrics is an immutable-ish snapshot of engine counters.
type Metrics struct {
	Sequence        uint64
	Segments        int
	LiveBytes       int64
	IngestAttempts  uint64
	IngestCommitted uint64
	IngestReused    uint64
	FlushCount      uint64
	CompactionCount uint64
	TempExtraBytes  int64
}
