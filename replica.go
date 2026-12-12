package tailreplica

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	CheckpointVersion = 1
	DefaultBatchBytes = 8 << 20
	MaxReplicaWindow  = 64 << 20
)

type Checkpoint struct {
	Version       int    `json:"version"`
	AppliedTxnID  uint64 `json:"applied_txn_id"`
	AppliedLSN    uint64 `json:"applied_lsn"`
	SourceOffset  int64  `json:"source_offset"`
	ReplicaOffset int64  `json:"replica_offset"`
}

type ReplicaMetrics struct {
	AppliedTransactions int   `json:"applied_transactions"`
	AppliedFrames       int   `json:"applied_frames"`
	AppliedBytes        int64 `json:"applied_bytes"`
	DuplicateLSN        int   `json:"duplicate_lsn"`
	Checkpoints         int   `json:"checkpoints"`
}

type ReplicaOptions struct {
	BatchBytes int
	MaxPayload uint32
	Sync       bool
}

type ReplicaResult struct {
	Metrics     ReplicaMetrics `json:"metrics"`
	Checkpoint  Checkpoint     `json:"checkpoint"`
	Memory      MemoryUsage    `json:"memory"`
	Phases      ReplicaPhases  `json:"phases"`
	ElapsedNS   int64          `json:"elapsed_ns"`
	SourceBytes int64          `json:"source_bytes"`
	CaughtUp    bool           `json:"caught_up"`
}

type ReplicaPhases struct {
	ScanNanos       int64 `json:"scan_nanos"`
	CopyNanos       int64 `json:"copy_nanos"`
	CheckpointNanos int64 `json:"checkpoint_nanos"`
}

type Replica struct {
	mu         sync.Mutex
	dir        string
	sourcePath string
	log        *os.File
	checkpoint Checkpoint
	sourceSize int64
	closed     bool
}

func OpenReplica(dir, sourcePath string) (*Replica, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	sourceInfo, err := os.Stat(sourcePath)
	if err != nil {
		return nil, err
	}
	r := &Replica{
		dir:        dir,
		sourcePath: sourcePath,
		sourceSize: sourceInfo.Size(),
		checkpoint: Checkpoint{Version: CheckpointVersion},
	}
	checkpointPath := filepath.Join(dir, "checkpoint.json")
	if data, readErr := os.ReadFile(checkpointPath); readErr == nil {
		if err := json.Unmarshal(data, &r.checkpoint); err != nil {
			return nil, fmt.Errorf("%w: %v", ErrCheckpoint, err)
		}
		if r.checkpoint.Version != CheckpointVersion {
			return nil, fmt.Errorf("%w: version %d", ErrCheckpoint, r.checkpoint.Version)
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return nil, readErr
	}
	if r.checkpoint.SourceOffset > sourceInfo.Size() || r.checkpoint.ReplicaOffset < 0 {
		return nil, fmt.Errorf("%w: offsets exceed source", ErrCheckpoint)
	}
	logPath := filepath.Join(dir, "replica.log")
	r.log, err = os.OpenFile(logPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	logInfo, err := r.log.Stat()
	if err != nil {
		r.log.Close()
		return nil, err
	}
	if r.checkpoint.ReplicaOffset == 0 && r.checkpoint.SourceOffset == 0 && logInfo.Size() > 0 {
		if err := r.recoverWithoutCheckpoint(logInfo.Size()); err != nil {
			r.log.Close()
			return nil, err
		}
	} else if logInfo.Size() < r.checkpoint.ReplicaOffset {
		r.log.Close()
		return nil, fmt.Errorf("%w: replica log shorter than checkpoint", ErrCheckpoint)
	} else if logInfo.Size() > r.checkpoint.ReplicaOffset {
		if err := r.log.Truncate(r.checkpoint.ReplicaOffset); err != nil {
			r.log.Close()
			return nil, err
		}
	}
	if _, err := r.log.Seek(r.checkpoint.ReplicaOffset, io.SeekStart); err != nil {
		r.log.Close()
		return nil, err
	}
	return r, nil
}

func (r *Replica) recoverWithoutCheckpoint(replicaSize int64) error {
	if replicaSize > r.sourceSize {
		return fmt.Errorf("%w: replica is longer than source", ErrCheckpoint)
	}
	replicaData := make([]byte, replicaSize)
	if _, err := r.log.ReadAt(replicaData, 0); err != nil {
		return err
	}
	sourceData := make([]byte, replicaSize)
	source, err := os.Open(r.sourcePath)
	if err != nil {
		return err
	}
	_, readErr := io.ReadFull(source, sourceData)
	source.Close()
	if readErr != nil {
		return readErr
	}
	if string(replicaData) != string(sourceData) {
		return fmt.Errorf("%w: replica prefix differs from source", ErrCheckpoint)
	}
	stats, err := ScanBytes(replicaData, 0, ScanExpectation{}, 0, nil)
	if err != nil {
		return err
	}
	if stats.CommittedOffset != replicaSize {
		if err := r.log.Truncate(stats.CommittedOffset); err != nil {
			return err
		}
		replicaSize = stats.CommittedOffset
	}
	r.checkpoint = Checkpoint{
		Version:       CheckpointVersion,
		AppliedTxnID:  stats.LastTxnID,
		AppliedLSN:    stats.LastLSN,
		SourceOffset:  replicaSize,
		ReplicaOffset: replicaSize,
	}
	return r.saveCheckpoint()
}

func (r *Replica) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	var first error
	if err := r.saveCheckpoint(); err != nil {
		first = err
	}
	if err := r.log.Close(); err != nil && first == nil {
		first = err
	}
	return first
}

func (r *Replica) Checkpoint() Checkpoint {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.checkpoint
}

func (r *Replica) saveCheckpoint() error {
	return writeJSON(filepath.Join(r.dir, "checkpoint.json"), r.checkpoint)
}
