package stagedlsm

import (
	"errors"
	"fmt"
)

var (
	// ErrNotFound means the key is absent at the requested sequence.
	ErrNotFound = errors.New("stagedlsm: key not found")
	// ErrReadOnly means recovery has not opened the write frontier yet.
	ErrReadOnly = errors.New("stagedlsm: store is in read-only recovery mode")
	// ErrNotReadable means the requested sequence crosses the readable prefix.
	ErrNotReadable = errors.New("stagedlsm: requested sequence is not verified")
	// ErrClosed means the store has been closed.
	ErrClosed = errors.New("stagedlsm: store is closed")
	// ErrRecoveryMemory means the configured recovery memory budget was hit.
	ErrRecoveryMemory = errors.New("stagedlsm: recovery memory budget exceeded")
	// ErrCorrupt means durable state could not be validated safely.
	ErrCorrupt = errors.New("stagedlsm: corrupt durable state")
)

type frontierError struct {
	kind   error
	seq    uint64
	status RecoveryStatus
}

func (e *frontierError) Error() string {
	return fmt.Sprintf("%v: seq=%d readable=%d writable=%d mode=%s",
		e.kind, e.seq, e.status.ReadableSeq, e.status.WritableSeq, e.status.Mode)
}

func (e *frontierError) Unwrap() error { return e.kind }

func notReadable(seq uint64, st RecoveryStatus) error {
	return &frontierError{kind: ErrNotReadable, seq: seq, status: st}
}

func readOnly(seq uint64, st RecoveryStatus) error {
	return &frontierError{kind: ErrReadOnly, seq: seq, status: st}
}
