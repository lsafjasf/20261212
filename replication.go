package tailreplica

import (
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
	"time"
)

func (r *Replica) Apply(opts ReplicaOptions) (ReplicaResult, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ReplicaResult{}, fmt.Errorf("replica is closed")
	}
	if opts.BatchBytes <= 0 {
		opts.BatchBytes = DefaultBatchBytes
	}
	if opts.BatchBytes > MaxReplicaWindow {
		opts.BatchBytes = MaxReplicaWindow
	}
	start := time.Now()
	source, err := os.Open(r.sourcePath)
	if err != nil {
		return ReplicaResult{}, err
	}
	defer source.Close()
	info, err := source.Stat()
	if err != nil {
		return ReplicaResult{}, err
	}
	if info.Size() < r.checkpoint.SourceOffset {
		return ReplicaResult{}, fmt.Errorf("source shrank below checkpoint: %d < %d", info.Size(), r.checkpoint.SourceOffset)
	}
	r.sourceSize = info.Size()

	sourceOffset := r.checkpoint.SourceOffset
	expect := ScanExpectation{LSN: r.checkpoint.AppliedLSN, TxnID: r.checkpoint.AppliedTxnID}
	metrics := ReplicaMetrics{}
	phases := ReplicaPhases{}
	buffer := make([]byte, 0, opts.BatchBytes)
	readOffset := sourceOffset
	windowStart := sourceOffset
	committedEnd := sourceOffset
	for readOffset < info.Size() {
		remaining := info.Size() - readOffset
		take := int64(opts.BatchBytes)
		if remaining < take {
			take = remaining
		}
		oldLen := len(buffer)
		if int64(cap(buffer)-oldLen) < take {
			newCap := oldLen + int(take)
			if newCap > MaxReplicaWindow {
				return ReplicaResult{}, ErrTransactionBig
			}
			grown := make([]byte, oldLen, newCap)
			copy(grown, buffer)
			buffer = grown
		}
		buffer = buffer[:oldLen+int(take)]
		read, err := source.ReadAt(buffer[oldLen:], readOffset)
		if err != nil && !errors.Is(err, io.EOF) {
			return ReplicaResult{}, err
		}
		if int64(read) != take {
			return ReplicaResult{}, io.ErrUnexpectedEOF
		}
		readOffset += take
		base := windowStart
		chunkStats, err := ScanBytes(buffer, base, expect, opts.MaxPayload, nil)
		if err != nil {
			return ReplicaResult{}, err
		}
		metrics.DuplicateLSN += chunkStats.DuplicateLSN
		if chunkStats.Transactions > 0 {
			metrics.AppliedTransactions += chunkStats.Transactions
			metrics.AppliedFrames += chunkStats.Frames
			expect.LSN = chunkStats.LastLSN
			expect.TxnID = chunkStats.LastTxnID
		}
		commitLen := chunkStats.CommittedOffset - base
		if commitLen > 0 {
			committedEnd = chunkStats.CommittedOffset
		}
		tailLen := int64(len(buffer)) - commitLen
		copy(buffer, buffer[commitLen:])
		buffer = buffer[:int(tailLen)]
		windowStart += commitLen
		if len(buffer) > 0 && readOffset >= info.Size() {
			break
		}
	}
	phases.ScanNanos = time.Since(start).Nanoseconds()
	copyStart := time.Now()
	appliedBytes := committedEnd - sourceOffset
	if appliedBytes > 0 {
		if err := copyPrefix(source, r.log, sourceOffset, r.checkpoint.ReplicaOffset, appliedBytes); err != nil {
			return ReplicaResult{}, err
		}
		metrics.AppliedBytes = appliedBytes
		sourceOffset = committedEnd
		r.checkpoint.SourceOffset = sourceOffset
		r.checkpoint.ReplicaOffset += appliedBytes
		r.checkpoint.AppliedLSN = expect.LSN
		r.checkpoint.AppliedTxnID = expect.TxnID
	}
	phases.CopyNanos = time.Since(copyStart).Nanoseconds()
	if opts.Sync {
		if err := r.log.Sync(); err != nil {
			return ReplicaResult{}, err
		}
	}
	checkpointStart := time.Now()
	if err := r.saveCheckpoint(); err != nil {
		return ReplicaResult{}, err
	}
	phases.CheckpointNanos = time.Since(checkpointStart).Nanoseconds()
	metrics.Checkpoints++
	if _, err := r.log.Seek(r.checkpoint.ReplicaOffset, io.SeekStart); err != nil {
		return ReplicaResult{}, err
	}
	return ReplicaResult{
		Metrics:     metrics,
		Checkpoint:  r.checkpoint,
		Memory:      ReadMemoryUsage(),
		Phases:      phases,
		ElapsedNS:   time.Since(start).Nanoseconds(),
		SourceBytes: info.Size(),
		CaughtUp:    r.checkpoint.SourceOffset == info.Size(),
	}, nil
}

func copyPrefix(source, replica *os.File, sourceOffset, replicaOffset, count int64) error {
	if _, err := source.Seek(sourceOffset, io.SeekStart); err != nil {
		return err
	}
	if _, err := replica.Seek(replicaOffset, io.SeekStart); err != nil {
		return err
	}
	if err := sendfileCopy(replica, source, sourceOffset, count); err == nil {
		return nil
	}
	if _, seekErr := replica.Seek(replicaOffset, io.SeekStart); seekErr != nil {
		return seekErr
	}
	if truncateErr := replica.Truncate(replicaOffset); truncateErr != nil {
		return truncateErr
	}
	if _, seekErr := source.Seek(sourceOffset, io.SeekStart); seekErr != nil {
		return seekErr
	}
	buf := make([]byte, 1<<20)
	remaining := count
	for remaining > 0 {
		chunk := int64(len(buf))
		if remaining < chunk {
			chunk = remaining
		}
		n, readErr := io.ReadFull(source, buf[:chunk])
		if readErr != nil {
			return readErr
		}
		if err := writeAll(replica, buf[:n]); err != nil {
			return err
		}
		remaining -= int64(n)
	}
	return nil
}

func sendfileCopy(replica, source *os.File, sourceOffset, count int64) error {
	offset := sourceOffset
	remaining := count
	for remaining > 0 {
		chunk := remaining
		if chunk > 1<<30 {
			chunk = 1 << 30
		}
		written, err := syscall.Sendfile(int(replica.Fd()), int(source.Fd()), &offset, int(chunk))
		remaining -= int64(written)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrUnexpectedEOF
		}
	}
	return nil
}

// MeasurePrefixScan is the catch-up baseline: read the same snapshot once,
// validate every frame including CRCs and transaction boundaries, and return
// the complete committed prefix. It does not write a replica or checkpoint.
func MeasurePrefixScan(path string) (ScanStats, int64, error) {
	start := time.Now()
	prefix, err := ReadPrefix(path)
	elapsed := time.Since(start).Nanoseconds()
	return prefix.Stats, elapsed, err
}
