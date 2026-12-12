package lsm

import (
	"context"
	"errors"
	"fmt"
)

const (
	maxRequestIDBytes = 1<<16 - 1
	maxKeyBytes       = 1 << 20
	writeBatchLimit   = 64
	writeChunkBytes   = 4 << 20
)

func (db *DB) Write(ctx context.Context, req WriteRequest) (WriteResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	req, err := db.normalizeRequest(req)
	if err != nil {
		db.notCommitted.Add(1)
		return WriteResult{RequestID: req.RequestID, State: StateNotCommitted}, err
	}
	db.writesSubmitted.Add(1)
	fp := fingerprint(req)

	for {
		db.reqMu.Lock()
		if db.closing.Load() || db.closed.Load() {
			db.reqMu.Unlock()
			return WriteResult{RequestID: req.RequestID, State: StateNotCommitted}, ErrClosed
		}
		existing := db.requests[req.RequestID]
		if existing != nil {
			if existing.fingerprint != fp {
				db.reqMu.Unlock()
				return WriteResult{RequestID: req.RequestID, State: existing.state()}, ErrRequestIDConflict
			}
			if existing.state() == StateNotCommitted {
				delete(db.requests, req.RequestID)
				db.reqMu.Unlock()
				continue
			}
			db.reqMu.Unlock()
			return db.waitEntry(ctx, existing, true)
		}

		reserve := int64(len(req.RequestID) + len(req.Key) + len(req.Value) + 320)
		indexCost := int64(len(req.RequestID) + 160)
		if !db.reserve(reserve, indexCost) {
			db.reqMu.Unlock()
			db.notCommitted.Add(1)
			return WriteResult{RequestID: req.RequestID, State: StateNotCommitted}, ErrMemoryLimit
		}
		req.Key = append([]byte(nil), req.Key...)
		req.Value = append([]byte(nil), req.Value...)
		entry := newRequestEntry(req, reserve, indexCost)
		db.requests[req.RequestID] = entry
		db.writeCh <- entry
		db.reqMu.Unlock()
		return db.waitEntry(ctx, entry, false)
	}
}

func (db *DB) Put(ctx context.Context, req WriteRequest) (WriteResult, error) {
	return db.Write(ctx, req)
}

func (db *DB) PutWithID(ctx context.Context, requestID string, key, value []byte) (WriteResult, error) {
	return db.Write(ctx, WriteRequest{RequestID: requestID, Key: key, Value: value})
}

func (db *DB) Delete(ctx context.Context, requestID string, key []byte) (WriteResult, error) {
	return db.Write(ctx, WriteRequest{RequestID: requestID, Key: key, Delete: true})
}

func (db *DB) normalizeRequest(req WriteRequest) (WriteRequest, error) {
	if req.RequestID == "" || len(req.RequestID) > maxRequestIDBytes {
		return req, fmt.Errorf("%w: request ID length", ErrInvalidRequest)
	}
	if len(req.Key) == 0 || len(req.Key) > maxKeyBytes {
		return req, fmt.Errorf("%w: key length", ErrInvalidRequest)
	}
	if req.Delete {
		req.Value = nil
	}
	if int64(len(req.Value)) > db.cfg.MaxRecordBytes {
		return req, fmt.Errorf("%w: value length", ErrInvalidRequest)
	}
	if int64(len(req.Key)+len(req.Value)+len(req.RequestID)) > db.cfg.MaxRecordBytes {
		return req, fmt.Errorf("%w: record too large", ErrInvalidRequest)
	}
	return req, nil
}

func (db *DB) reserve(recordBytes, indexCost int64) bool {
	db.memMu.Lock()
	defer db.memMu.Unlock()
	projected := db.resident.Load() + db.pendingBytes + db.indexBytes + recordBytes + indexCost
	if projected > db.cfg.MaxMemoryBytes {
		return false
	}
	db.pendingBytes += recordBytes
	db.indexBytes += indexCost
	return true
}

func (db *DB) releasePending(e *requestEntry) {
	db.memMu.Lock()
	db.pendingBytes -= e.reserved
	if db.pendingBytes < 0 {
		db.pendingBytes = 0
	}
	db.memMu.Unlock()
	e.reserved = 0
}

func (db *DB) releaseIndex(e *requestEntry) {
	db.memMu.Lock()
	db.indexBytes -= e.indexCost
	if db.indexBytes < 0 {
		db.indexBytes = 0
	}
	db.memMu.Unlock()
	e.indexCost = 0
}

func (db *DB) waitEntry(ctx context.Context, e *requestEntry, duplicate bool) (WriteResult, error) {
	select {
	case <-e.done:
		return db.resultFromEntry(e, duplicate)
	case <-ctx.Done():
		state := e.state()
		select {
		case <-e.done:
			return db.resultFromEntry(e, duplicate)
		default:
		}
		result := WriteResult{RequestID: e.id, State: state, Seq: e.seq.Load(), Duplicate: duplicate}
		if state == StatePersisted {
			return result, nil
		}
		if state == StatePendingRecovery {
			return result, fmt.Errorf("%w: %w", ErrCommitUnknown, ctx.Err())
		}
		return result, ctx.Err()
	}
}

func (db *DB) resultFromEntry(e *requestEntry, duplicate bool) (WriteResult, error) {
	state := e.state()
	result := WriteResult{RequestID: e.id, State: state, Seq: e.seq.Load(), Duplicate: duplicate}
	if duplicate && state == StatePersisted {
		db.duplicates.Add(1)
	}
	return result, e.err
}

func (db *DB) executeBatch(batch []*requestEntry) {
	if len(batch) == 0 {
		return
	}
	records := make([]record, 0, len(batch))
	for _, e := range batch {
		seq := db.nextSeq.Add(1)
		e.seq.Store(seq)
		e.stage.Store(int32(stageAppending))
		records = append(records, record{
			RequestID: e.req.RequestID,
			Key:       e.req.Key,
			Value:     e.req.Value,
			Seq:       seq,
			Tombstone: e.req.Delete,
		})
	}

	db.stateMu.Lock()
	if db.activeWAL == nil {
		db.walID++
		w, err := createWAL(db.dir, db.walID)
		if err != nil {
			db.stateMu.Unlock()
			db.failNotCommitted(batch, err)
			return
		}
		db.activeWAL = w
	}
	wal := db.activeWAL
	db.stateMu.Unlock()

	for start := 0; start < len(records); {
		end := start
		bytes := 0
		for end < len(records) {
			n := len(encodeRecord(records[end]))
			if end > start && bytes+n > writeChunkBytes {
				break
			}
			bytes += n
			end++
		}
		if err := wal.appendRecords(records[start:end]); err != nil {
			db.failUnknown(batch, err)
			return
		}
		start = end
	}
	for _, e := range batch {
		e.stage.Store(int32(stageAppended))
	}
	if err := wal.sync(db.cfg); err != nil {
		db.failUnknown(batch, err)
		return
	}
	for _, e := range batch {
		e.stage.Store(int32(stageDurable))
	}

	for i, e := range batch {
		rec := records[i]
		delta := db.active.put(rec)
		db.commitPending(e, delta)
		e.req.Key = nil
		e.req.Value = nil
		e.finish(stageApplied, e.seq.Load(), nil)
		db.persisted.Add(1)
	}
	if db.active.size() >= db.cfg.MemTableBytes {
		_ = db.flushActive()
	}
}

func (db *DB) commitPending(e *requestEntry, residentDelta int64) {
	db.memMu.Lock()
	db.pendingBytes -= e.reserved
	if db.pendingBytes < 0 {
		db.pendingBytes = 0
	}
	db.resident.Add(residentDelta)
	db.memMu.Unlock()
	e.reserved = 0
}

func (db *DB) failNotCommitted(batch []*requestEntry, err error) {
	for _, e := range batch {
		e.finish(stageNotCommitted, e.seq.Load(), err)
		db.releasePending(e)
		db.releaseIndex(e)
		db.reqMu.Lock()
		if db.requests[e.id] == e {
			delete(db.requests, e.id)
		}
		db.reqMu.Unlock()
		db.notCommitted.Add(1)
	}
}

func (db *DB) failUnknown(batch []*requestEntry, cause error) {
	err := fmt.Errorf("%w: %v", ErrCommitUnknown, cause)
	for _, e := range batch {
		e.req.Key = nil
		e.req.Value = nil
		db.releasePending(e)
		e.finish(stageUnknown, e.seq.Load(), err)
		db.pendingRecovery.Add(1)
	}
}

func (db *DB) isPendingCheck(e *requestEntry) bool {
	return errors.Is(e.err, ErrCommitUnknown)
}
