package lsm

import (
	"errors"
	"os"
	"time"
)

// State is the externally visible result of a request-ID lookup.
type State uint8

const (
	// StateNotCommitted means no durable record is known and no accepted
	// operation can still commit. Reusing the request ID is safe.
	StateNotCommitted State = iota
	// StatePendingRecovery means the request was accepted, but this process
	// cannot yet prove that it is durable and applied. A crash may either
	// publish it during WAL replay or leave it absent.
	StatePendingRecovery
	// StatePersisted means the WAL record is durable and the update is applied.
	StatePersisted
)

const (
	NotCommitted    = StateNotCommitted
	PendingRecovery = StatePendingRecovery
	Persisted       = StatePersisted
)

func (s State) String() string {
	switch s {
	case StateNotCommitted:
		return "not_committed"
	case StatePendingRecovery:
		return "pending_recovery"
	case StatePersisted:
		return "persisted"
	default:
		return "unknown"
	}
}

var (
	ErrClosed             = errors.New("lsm: database is closed")
	ErrInvalidRequest     = errors.New("lsm: invalid write request")
	ErrRequestIDConflict  = errors.New("lsm: request ID reused with different contents")
	ErrMemoryLimit        = errors.New("lsm: memory budget exceeded")
	ErrCommitUnknown      = errors.New("lsm: commit outcome is pending recovery")
	ErrConfirmationTimed  = errors.New("lsm: confirmation did not settle in time")
	ErrCorruptWAL         = errors.New("lsm: corrupt write-ahead log")
	ErrCorruptTable       = errors.New("lsm: corrupt sorted table")
	ErrUnsupportedVersion = errors.New("lsm: unsupported on-disk version")
)

// WriteRequest is an idempotent mutation. RequestID is the permanent
// idempotency key and must be reused verbatim when a caller retries.
type WriteRequest struct {
	RequestID string
	Key       []byte
	Value     []byte
	Delete    bool
}

type WriteResult struct {
	RequestID string
	State     State
	Seq       uint64
	Duplicate bool
}

type Confirmation struct {
	RequestID string
	State     State
	Seq       uint64
	Duplicate bool
}

type Metrics struct {
	WritesSubmitted       uint64
	Persisted             uint64
	Duplicates            uint64
	NotCommitted          uint64
	PendingRecovery       uint64
	FalseSuccess          uint64
	DuplicateApplications uint64
	TornWALRecords        uint64
	Recoveries            uint64
	Flushes               uint64
	Compactions           uint64
	LogicalMemoryBytes    int64
}

// Config controls durability and resource bounds. The zero value is not valid;
// use DefaultConfig.
type Config struct {
	Dir            string
	SyncWAL        bool
	MemTableBytes  int64
	MaxMemoryBytes int64
	MaxRecordBytes int64
	ConfirmTimeout time.Duration
	FlushOnClose   bool

	// Fsync is an optional fault-injection seam. Nil uses (*os.File).Sync.
	Fsync func(*os.File) error
}

func DefaultConfig(dir string) Config {
	return Config{
		Dir:            dir,
		SyncWAL:        true,
		MemTableBytes:  4 << 20,
		MaxMemoryBytes: 384 << 20,
		MaxRecordBytes: 128 << 20,
		ConfirmTimeout: 8 * time.Second,
		FlushOnClose:   true,
	}
}

// Options is a small alias that makes embedding the store less verbose.
type Options = Config
