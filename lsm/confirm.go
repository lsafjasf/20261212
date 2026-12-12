package lsm

import (
	"context"
	"time"
)

const cfgDefaultConfirmTimeout = 8 * time.Second

// Status is a non-blocking lookup. Unknown request IDs are not committed.
func (db *DB) Status(requestID string) State {
	db.reqMu.Lock()
	entry := db.requests[requestID]
	db.reqMu.Unlock()
	if entry == nil {
		return StateNotCommitted
	}
	return entry.state()
}

func (db *DB) ConfirmStatus(requestID string) State {
	return db.Status(requestID)
}

// Confirm waits for an accepted request to settle, bounded by ctx and the
// configured confirmation timeout. A still-uncertain result is returned as
// pending_recovery with ErrConfirmationTimed; callers must not reapply it.
func (db *DB) Confirm(ctx context.Context, requestID string) (Confirmation, error) {
	return db.confirm(ctx, requestID, false)
}

// ConfirmWrite is the explicit alias used by commit-result mode.
func (db *DB) ConfirmWrite(ctx context.Context, requestID string) (Confirmation, error) {
	return db.confirm(ctx, requestID, false)
}

// AwaitCommit is useful when the same request ID is being retried.
func (db *DB) AwaitCommit(ctx context.Context, requestID string) (Confirmation, error) {
	return db.confirm(ctx, requestID, true)
}

func (db *DB) confirm(ctx context.Context, requestID string, duplicate bool) (Confirmation, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	db.reqMu.Lock()
	entry := db.requests[requestID]
	db.reqMu.Unlock()
	if entry == nil {
		return Confirmation{RequestID: requestID, State: StateNotCommitted}, nil
	}
	result := func() (Confirmation, error) {
		state := entry.state()
		out := Confirmation{
			RequestID: requestID,
			State:     state,
			Seq:       entry.seq.Load(),
			Duplicate: duplicate,
		}
		if state != StatePendingRecovery {
			return out, entry.err
		}
		if entry.err != nil {
			return out, entry.err
		}
		return out, nil
	}

	select {
	case <-entry.done:
		return result()
	default:
	}

	timer := time.NewTimer(db.cfg.ConfirmTimeout)
	defer timer.Stop()
	select {
	case <-entry.done:
		return result()
	case <-ctx.Done():
		out, _ := result()
		return out, ErrConfirmationTimed
	case <-timer.C:
		out, _ := result()
		return out, ErrConfirmationTimed
	}
}
