package stagedlsm

import (
	"fmt"
	"io"
)

// checkpointLocked requires writeMu. It writes an atomic full checkpoint and
// then drains the WAL. A crash between rename and truncate is harmless because
// recovery skips WAL records at or below CheckpointSeq.
func (s *Store) checkpointLocked() error {
	if s.wal == nil {
		return ErrClosed
	}
	s.dataMu.RLock()
	seq := s.seq
	err := writeCheckpoint(s.checkpointPath, seq, s.data, s.opts.MaxRecordBytes)
	s.dataMu.RUnlock()
	if err != nil {
		return fmt.Errorf("stagedlsm: checkpoint: %w", err)
	}

	if err := s.wal.Truncate(0); err != nil {
		return fmt.Errorf("stagedlsm: truncate WAL after checkpoint: %w", err)
	}
	if err := s.wal.Sync(); err != nil {
		return fmt.Errorf("stagedlsm: sync truncated WAL: %w", err)
	}
	if _, err := s.wal.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("stagedlsm: seek WAL after checkpoint: %w", err)
	}
	s.walBytes = 0

	s.dataMu.Lock()
	status := s.state.Load().status
	status.CheckpointSeq = seq
	status.WALBytes = 0
	s.state.Store(&recoveryStatusBox{status: status})
	s.dataMu.Unlock()
	return nil
}
