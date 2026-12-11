package stagedlsm

import (
	"fmt"
	"time"
)

// Mode describes which operations the store can safely serve.
type Mode uint8

const (
	// ModeReadOnlyBypass serves reads from a verified snapshot while the WAL
	// suffix is being checked. New writes are rejected with ErrReadOnly.
	ModeReadOnlyBypass Mode = iota + 1
	// ModeReadWrite is the fully recovered state.
	ModeReadWrite
	// ModeClosed rejects all operations.
	ModeClosed
)

func (m Mode) String() string {
	switch m {
	case ModeReadOnlyBypass:
		return "read-only-bypass"
	case ModeReadWrite:
		return "read-write"
	case ModeClosed:
		return "closed"
	default:
		return fmt.Sprintf("mode(%d)", m)
	}
}

// RecoveryStatus is an immutable snapshot of recovery progress.
//
// The verified range is [1, ReadableSeq], the writable range is [1,
// WritableSeq], and the suffix that still needs checking starts at
// ReadableSeq+1. During recovery WritableSeq deliberately remains at the
// checkpoint frontier: appending a new sequence before the suffix has been
// checked would risk a false-positive write.
type RecoveryStatus struct {
	Mode Mode

	CheckpointSeq uint64
	ReadableSeq   uint64
	WritableSeq   uint64
	VerifyingFrom uint64

	// ObservedSeq and ScannedBytes describe the physical scan frontier. They
	// are diagnostics, not read/write visibility promises.
	ObservedSeq  uint64
	ScannedBytes int64
	WALBytes     int64

	RecoveryStartedAt   time.Time
	RecoveryCompletedAt time.Time
	RecoveryElapsed     time.Duration
	ReadableAdvancedAt  time.Time
	WritableAdvancedAt  time.Time
	// LevelSkew is the delay from the final readable-frontier publication to
	// opening the write frontier. Options.PromotionDelay is capped at 3s.
	LevelSkew time.Duration

	RecoveredRecords uint64
	RecoveredBytes   int64
	MemoryBytes      int64
	DiscardedTail    int64
	LastError        string
}

// CanRead reports whether seq is inside the verified prefix.
func (s RecoveryStatus) CanRead(seq uint64) bool {
	return seq > 0 && seq <= s.ReadableSeq
}

// CanWrite reports whether the store currently accepts a new mutation.
func (s RecoveryStatus) CanWrite() bool {
	return s.Mode == ModeReadWrite && s.WritableSeq == s.ReadableSeq
}

// Suffix returns the start of the sequence interval whose durability is still
// being checked. The WAL may contain records beyond ObservedSeq, so
// WALBytes/ScannedBytes rather than a sequence end bound scan progress.
func (s RecoveryStatus) Suffix() (from uint64, ok bool) {
	if s.Mode != ModeReadOnlyBypass {
		return 0, false
	}
	return s.ReadableSeq + 1, true
}

// RecoveryProgress is emitted after each batch has been installed atomically.
type RecoveryProgress struct {
	Mode             Mode
	Completed        bool
	ReadableSeq      uint64
	WritableSeq      uint64
	VerifyingFrom    uint64
	ObservedSeq      uint64
	ScannedBytes     int64
	RecoveredRecords uint64
	RecoveredBytes   int64
	MemoryBytes      int64
}
