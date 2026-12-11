package stagedlsm

import (
	"context"
	"fmt"
	"io"
)

// Put durably appends a value and returns its sequence. It rejects writes
// until the entire suffix has been verified.
func (s *Store) Put(ctx context.Context, key string, value []byte) (uint64, error) {
	return s.mutate(ctx, key, value, false)
}

// Delete durably appends a tombstone.
func (s *Store) Delete(ctx context.Context, key string) (uint64, error) {
	return s.mutate(ctx, key, nil, true)
}

func (s *Store) mutate(ctx context.Context, key string, value []byte, tombstone bool) (uint64, error) {
	if key == "" {
		return 0, fmt.Errorf("stagedlsm: empty key")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if s.closed.Load() {
		return 0, ErrClosed
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed.Load() {
		return 0, ErrClosed
	}
	s.dataMu.RLock()
	status := s.state.Load().status
	seq := s.seq
	s.dataMu.RUnlock()
	if s.recovering.Load() {
		return 0, readOnly(seq+1, status)
	}
	if !status.CanWrite() {
		if status.Mode == ModeClosed {
			return 0, ErrClosed
		}
		return 0, readOnly(seq+1, status)
	}

	seq++
	stored := append([]byte(nil), value...)
	frame := encodeWALFrame(recordPayload{
		seq:       seq,
		key:       key,
		value:     stored,
		tombstone: tombstone,
	})
	oldOffset := s.walBytes
	if _, err := s.wal.Seek(oldOffset, io.SeekStart); err != nil {
		return 0, err
	}
	if err := writeFull(s.wal, frame); err != nil {
		s.rollbackFrame(oldOffset)
		return 0, err
	}
	if !s.opts.DisableFSync {
		if err := s.wal.Sync(); err != nil {
			s.rollbackFrame(oldOffset)
			return 0, err
		}
	}
	s.walBytes = oldOffset + int64(len(frame))

	s.dataMu.Lock()
	s.data[key] = append(s.data[key], cell{seq: seq, value: stored, tombstone: tombstone})
	s.seq = seq
	status = s.state.Load().status
	status.ReadableSeq = seq
	status.WritableSeq = seq
	status.ObservedSeq = seq
	status.VerifyingFrom = seq + 1
	status.WALBytes = s.walBytes
	s.state.Store(&recoveryStatusBox{status: status})
	s.dataMu.Unlock()

	if s.walBytes >= s.opts.CheckpointWALBytes {
		if err := s.checkpointLocked(); err != nil {
			s.recordWarning(err)
		}
	}
	return seq, nil
}

func (s *Store) rollbackFrame(offset int64) {
	_ = s.wal.Truncate(offset)
	_, _ = s.wal.Seek(offset, io.SeekStart)
}

func (s *Store) recordWarning(err error) {
	s.dataMu.Lock()
	status := s.state.Load().status
	status.LastError = err.Error()
	s.state.Store(&recoveryStatusBox{status: status})
	s.dataMu.Unlock()
}
