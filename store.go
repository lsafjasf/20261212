package stagedlsm

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

const (
	checkpointName = "CURRENT.ckp"
	walName        = "wal.log"
)

type errorBox struct {
	err error
}

// Store is an LSM-style key/value store with staged WAL recovery.
type Store struct {
	dir            string
	opts           Options
	checkpointPath string
	walPath        string
	now            func() time.Time

	writeMu sync.Mutex
	dataMu  sync.RWMutex
	data    map[string][]cell
	seq     uint64

	wal      *os.File
	walBytes int64

	recovering atomic.Bool
	closed     atomic.Bool
	state      atomic.Pointer[recoveryStatusBox]
	recovery   atomic.Pointer[errorBox]
	done       chan struct{}
	closeOnce  sync.Once
	closeErr   error
}

type recoveryStatusBox struct {
	status RecoveryStatus
}

// Open loads the durable checkpoint synchronously, then verifies the WAL
// suffix in the background. Reads are available as soon as Open returns;
// writes remain fenced until WaitForRecovery reports success.
func Open(dir string, opts Options) (*Store, error) {
	if dir == "" {
		return nil, fmt.Errorf("stagedlsm: empty directory")
	}
	opts = opts.withDefaults()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}

	s := &Store{
		dir:            dir,
		opts:           opts,
		checkpointPath: filepath.Join(dir, checkpointName),
		walPath:        filepath.Join(dir, walName),
		now:            time.Now,
		data:           make(map[string][]cell),
		done:           make(chan struct{}),
		recovering:     atomic.Bool{},
	}
	seq, data, err := readCheckpoint(s.checkpointPath, opts.MaxRecordBytes)
	if err != nil {
		return nil, err
	}
	s.data = data
	s.seq = seq

	wal, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	walSize, err := fileSize(wal)
	if err != nil {
		_ = wal.Close()
		return nil, err
	}
	s.wal = wal
	s.walBytes = walSize

	started := s.now()
	status := RecoveryStatus{
		Mode:              ModeReadOnlyBypass,
		CheckpointSeq:     seq,
		ReadableSeq:       seq,
		WritableSeq:       seq,
		VerifyingFrom:     seq + 1,
		ObservedSeq:       seq,
		WALBytes:          walSize,
		RecoveryStartedAt: started,
	}
	s.state.Store(&recoveryStatusBox{status: status})
	s.recovering.Store(true)

	go s.recoverWAL()
	return s, nil
}

// Status returns a lock-free snapshot of recovery frontiers.
func (s *Store) Status() RecoveryStatus {
	box := s.state.Load()
	if box == nil {
		return RecoveryStatus{Mode: ModeClosed}
	}
	status := box.status
	if status.RecoveryCompletedAt.IsZero() && !status.RecoveryStartedAt.IsZero() {
		status.RecoveryElapsed = s.now().Sub(status.RecoveryStartedAt)
	}
	return status
}

// WaitForRecovery waits until background verification succeeds or fails.
func (s *Store) WaitForRecovery(ctx context.Context) error {
	select {
	case <-s.done:
		if box := s.recovery.Load(); box != nil {
			return box.err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) setRecoveryError(err error) {
	s.recovery.Store(&errorBox{err: err})
	s.dataMu.Lock()
	status := s.state.Load().status
	status.LastError = err.Error()
	s.state.Store(&recoveryStatusBox{status: status})
	s.dataMu.Unlock()
}

// Close waits for recovery, checkpoints the visible state, and closes the WAL.
func (s *Store) Close() error {
	s.closeOnce.Do(func() {
		<-s.done
		s.writeMu.Lock()
		defer s.writeMu.Unlock()

		recoveryErr := error(nil)
		if box := s.recovery.Load(); box != nil {
			recoveryErr = box.err
		}
		if recoveryErr == nil {
			if err := s.checkpointLocked(); err != nil {
				s.closeErr = err
			}
		}
		if s.wal != nil {
			if err := s.wal.Close(); err != nil && s.closeErr == nil {
				s.closeErr = err
			}
			s.wal = nil
		}
		s.closed.Store(true)
		s.dataMu.Lock()
		status := s.state.Load().status
		status.Mode = ModeClosed
		s.state.Store(&recoveryStatusBox{status: status})
		s.dataMu.Unlock()
	})
	return s.closeErr
}
