package stagedlsm

import (
	"fmt"
	"time"
)

func (s *Store) recoverWAL() {
	defer close(s.done)

	status := s.state.Load().status
	checkpointSeq := status.CheckpointSeq
	walSize := status.WALBytes
	scanner := newWALScanner(s.wal, walSize, s.opts.MaxRecordBytes)

	batch := make(map[string]cell)
	lastSeq := checkpointSeq
	observedSeq := checkpointSeq
	scanBytes := int64(0)
	recoveredRecords := uint64(0)
	recoveredBytes := int64(0)
	memoryBytes := int64(0)
	pendingBytes := int64(0)
	pendingRecords := uint64(0)

	fail := func(err error) {
		status := s.state.Load().status
		status.RecoveryCompletedAt = s.now()
		status.RecoveryElapsed = status.RecoveryCompletedAt.Sub(status.RecoveryStartedAt)
		status.LastError = err.Error()
		s.recovery.Store(&errorBox{err: err})
		s.dataMu.Lock()
		s.state.Store(&recoveryStatusBox{status: status})
		s.dataMu.Unlock()
		s.recovering.Store(false)
	}

	for {
		record, ok, err := scanner.next()
		if err != nil {
			fail(fmt.Errorf("%w: WAL read: %v", ErrCorrupt, err))
			return
		}
		if !ok {
			break
		}
		scanBytes = record.endOffset
		if record.payload.seq > observedSeq {
			observedSeq = record.payload.seq
		}
		if record.payload.seq <= checkpointSeq {
			continue
		}
		if record.payload.seq != lastSeq+1 {
			fail(fmt.Errorf("%w: WAL sequence gap after %d, got %d",
				ErrCorrupt, lastSeq, record.payload.seq))
			return
		}
		cost := recoveryCost(record.payload)
		if memoryBytes+cost > s.opts.MaxRecoveryMemory {
			fail(fmt.Errorf("%w: used=%d required=%d limit=%d",
				ErrRecoveryMemory, memoryBytes, cost, s.opts.MaxRecoveryMemory))
			return
		}
		memoryBytes += cost
		recoveredBytes += cost
		recoveredRecords++
		pendingRecords++
		pendingBytes += cost
		lastSeq = record.payload.seq
		batch[record.payload.key] = cell{
			seq:       record.payload.seq,
			value:     record.payload.value,
			tombstone: record.payload.tombstone,
		}
		if pendingBytes >= s.opts.RecoveryBatchBytes ||
			len(batch) >= s.opts.RecoveryBatchEntries {
			s.publishBatch(batch, lastSeq, observedSeq, scanBytes,
				recoveredRecords, recoveredBytes, memoryBytes)
			emitProgress(s.opts, s.state.Load().status, recoveredRecords,
				recoveredBytes, memoryBytes)
			batch = make(map[string]cell)
			pendingBytes = 0
			pendingRecords = 0
		}
	}
	if pendingRecords > 0 || lastSeq > checkpointSeq {
		s.publishBatch(batch, lastSeq, observedSeq, scanBytes,
			recoveredRecords, recoveredBytes, memoryBytes)
		emitProgress(s.opts, s.state.Load().status, recoveredRecords,
			recoveredBytes, memoryBytes)
	}

	validEnd := scanner.lastGood
	discarded := walSize - validEnd
	if discarded < 0 {
		discarded = 0
	}
	if err := s.wal.Truncate(validEnd); err != nil {
		fail(fmt.Errorf("%w: truncate WAL: %v", ErrCorrupt, err))
		return
	}
	if _, err := s.wal.Seek(validEnd, 0); err != nil {
		fail(fmt.Errorf("%w: seek WAL: %v", ErrCorrupt, err))
		return
	}
	if !s.opts.DisableFSync {
		if err := s.wal.Sync(); err != nil {
			fail(fmt.Errorf("%w: sync WAL: %v", ErrCorrupt, err))
			return
		}
	}

	readableAt := s.now()
	s.setReadableComplete(lastSeq, observedSeq, scanBytes, discarded, readableAt)
	if s.opts.PromotionDelay > 0 {
		time.Sleep(s.opts.PromotionDelay)
	}

	s.writeMu.Lock()
	s.walBytes = validEnd
	s.recovering.Store(false)
	writableAt := s.now()
	s.dataMu.Lock()
	status = s.state.Load().status
	status.Mode = ModeReadWrite
	status.WritableSeq = status.ReadableSeq
	status.VerifyingFrom = status.ReadableSeq + 1
	status.WritableAdvancedAt = writableAt
	status.LevelSkew = writableAt.Sub(status.ReadableAdvancedAt)
	status.RecoveryCompletedAt = writableAt
	status.RecoveryElapsed = writableAt.Sub(status.RecoveryStartedAt)
	s.state.Store(&recoveryStatusBox{status: status})
	s.dataMu.Unlock()
	s.writeMu.Unlock()

	final := s.state.Load().status
	emitProgress(s.opts, final, recoveredRecords, recoveredBytes, memoryBytes)
}

func (s *Store) publishBatch(batch map[string]cell, lastSeq, observedSeq uint64, scanBytes int64,
	records uint64, bytes, memoryBytes int64) {
	s.dataMu.Lock()
	for key, value := range batch {
		versions := s.data[key]
		if len(versions) > 0 && versions[len(versions)-1].seq >= value.seq {
			continue
		}
		// Reuse the immutable WAL payload; batch itself is discarded here.
		s.data[key] = append(versions, value)
	}
	s.seq = lastSeq
	status := s.state.Load().status
	if lastSeq > status.ReadableSeq {
		status.ReadableSeq = lastSeq
		status.ReadableAdvancedAt = s.now()
	}
	status.ObservedSeq = observedSeq
	status.ScannedBytes = scanBytes
	status.VerifyingFrom = status.ReadableSeq + 1
	status.RecoveredRecords = records
	status.RecoveredBytes = bytes
	status.MemoryBytes = memoryBytes
	s.state.Store(&recoveryStatusBox{status: status})
	s.dataMu.Unlock()
}

func (s *Store) setReadableComplete(lastSeq, observedSeq uint64, scanBytes int64,
	discarded int64, at time.Time) {
	s.dataMu.Lock()
	status := s.state.Load().status
	status.ReadableSeq = lastSeq
	status.ObservedSeq = observedSeq
	status.ScannedBytes = scanBytes
	status.VerifyingFrom = lastSeq + 1
	status.DiscardedTail = discarded
	status.ReadableAdvancedAt = at
	s.state.Store(&recoveryStatusBox{status: status})
	s.dataMu.Unlock()
}

func emitProgress(opts Options, status RecoveryStatus, records uint64,
	bytes, memoryBytes int64) {
	if opts.OnRecoveryProgress == nil {
		return
	}
	opts.OnRecoveryProgress(RecoveryProgress{
		Mode:             status.Mode,
		Completed:        status.Mode == ModeReadWrite,
		ReadableSeq:      status.ReadableSeq,
		WritableSeq:      status.WritableSeq,
		VerifyingFrom:    status.VerifyingFrom,
		ObservedSeq:      status.ObservedSeq,
		ScannedBytes:     status.ScannedBytes,
		RecoveredRecords: records,
		RecoveredBytes:   bytes,
		MemoryBytes:      memoryBytes,
	})
}
