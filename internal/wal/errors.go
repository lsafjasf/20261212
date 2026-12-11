package wal

import "errors"

var (
	// ErrInvalidConfig indicates missing or contradictory WAL configuration.
	ErrInvalidConfig = errors.New("wal: invalid configuration")
	// ErrClosed indicates operations on a closed WAL.
	ErrClosed = errors.New("wal: closed")
	// ErrSegmentNotFound indicates the catalog has no such segment ID.
	ErrSegmentNotFound = errors.New("wal: segment not found")
	// ErrActiveSegment indicates migration was requested for the open segment.
	ErrActiveSegment = errors.New("wal: active segment is not migratable")
	// ErrTierNotFound indicates a configured tier name is absent.
	ErrTierNotFound = errors.New("wal: tier not found")
	// ErrMigrationChecksum indicates copied bytes failed verification.
	ErrMigrationChecksum = errors.New("wal: migration checksum verification failed")
	// ErrManifest indicates the persisted catalog cannot be loaded or saved.
	ErrManifest = errors.New("wal: manifest error")
)

// CorruptSegmentError identifies a segment and byte offset with bad data.
type CorruptSegmentError struct {
	SegmentID uint64
	Name      string
	Offset    int64
	Err       error
}

func (e *CorruptSegmentError) Error() string {
	return "wal: corrupt segment " + e.Name + ": " + e.Err.Error()
}

func (e *CorruptSegmentError) Unwrap() error { return e.Err }
