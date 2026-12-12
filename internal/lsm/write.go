package lsm

import (
	"errors"
	"fmt"
	"os"
)

// Put stores value under key with the next monotonic sequence.
func (e *Engine) Put(key, value []byte) error {
	_, err := e.PutVersion(key, value)
	return err
}

// Delete writes a tombstone with the next monotonic sequence.
func (e *Engine) Delete(key []byte) error {
	_, err := e.DeleteVersion(key)
	return err
}

// PutVersion commits a put and returns its assigned sequence. The sequence is
// the linearisation point used by the benchmark oracle to reconstruct the
// exact view at a backup fence.
func (e *Engine) PutVersion(key, value []byte) (uint64, error) {
	if len(key) == 0 {
		return 0, ErrEmptyKey
	}
	if len(value) > 1<<30 {
		return 0, errors.New("lsm: value too large")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return 0, ErrClosed
	}
	e.seq++
	seq := e.seq
	entry := Entry{Key: key, Value: value, Seq: seq, Kind: KindPut}
	if err := e.wal.append(entry); err != nil {
		return 0, err
	}
	e.mem.add(entry)
	e.updateLiveLocked(entry)
	if e.mem.sizeBytes() >= e.opts.MemtableBytes {
		if _, err := e.freezeActiveLocked(); err != nil {
			return 0, err
		}
	}
	return seq, nil
}

// DeleteVersion commits a tombstone and returns its sequence.
func (e *Engine) DeleteVersion(key []byte) (uint64, error) {
	if len(key) == 0 {
		return 0, ErrEmptyKey
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return 0, ErrClosed
	}
	e.seq++
	seq := e.seq
	entry := Entry{Key: key, Seq: seq, Kind: KindDelete}
	if err := e.wal.append(entry); err != nil {
		return 0, err
	}
	e.mem.add(entry)
	e.updateLiveLocked(entry)
	if e.mem.sizeBytes() >= e.opts.MemtableBytes {
		if _, err := e.freezeActiveLocked(); err != nil {
			return 0, err
		}
	}
	return seq, nil
}

// updateLiveLocked maintains the latest-committed logical byte accounting.
// Commit order equals sequence order, so applying each mutation in turn keeps
// the map aligned with the newest version per key.
func (e *Engine) updateLiveLocked(entry Entry) {
	key := string(entry.Key)
	if old, ok := e.live[key]; ok {
		e.logicalBytes -= old
		delete(e.live, key)
	}
	if entry.Kind == KindPut {
		size := int64(len(entry.Key) + len(entry.Value))
		e.live[key] = size
		e.logicalBytes += size
	}
	if e.logicalBytes < 0 {
		e.logicalBytes = 0
	}
}

// freezeActiveLocked swaps the active memtable for a fresh one, rotates the
// WAL generation and queues the frozen generation for flush. The caller holds
// e.mu (write lock).
func (e *Engine) freezeActiveLocked() (*flushJob, error) {
	if e.mem == nil || e.mem.lenKeys() == 0 {
		return nil, nil
	}
	frozen := e.mem
	oldWAL := e.wal
	job := &flushJob{
		id:      e.allocIDLocked(),
		mem:     frozen,
		wal:     oldWAL,
		walPath: oldWAL.path,
		done:    make(chan struct{}),
	}
	walID := e.allocIDLocked()
	wal, err := openWALSegment(walPath(e.opts.Dir, walID), e.opts.SyncWrites)
	if err != nil {
		return nil, err
	}
	e.wal = wal
	e.mem = newMemTable()
	e.frozen = append(e.frozen, job)
	select {
	case e.flushWake <- struct{}{}:
	default:
	}
	return job, nil
}

// Snapshot fences a consistent view at the current sequence. The fence is a
// short critical section: sequence read, memtable swap and table pinning. All
// heavy merging and export happen later without the commit lock.
func (e *Engine) Snapshot() (*Snapshot, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil, ErrClosed
	}
	if e.mem.lenKeys() > 0 {
		if _, err := e.freezeActiveLocked(); err != nil {
			return nil, err
		}
	}
	snapshot := &Snapshot{engine: e, seq: e.seq}
	for _, job := range e.frozen {
		snapshot.mems = append(snapshot.mems, job.mem)
	}
	for _, level := range e.levels {
		for _, table := range level {
			table.refs++
			snapshot.tables = append(snapshot.tables, table)
		}
	}
	return snapshot, nil
}

// unpinTables releases snapshot pins and unlinks files that compaction already
// retired once their refcount reaches zero.
func (e *Engine) unpinTables(tables []*SSTable) error {
	e.mu.Lock()
	var unlink []string
	for _, table := range tables {
		if table.refs > 0 {
			table.refs--
		}
		if table.removed && table.refs == 0 {
			unlink = append(unlink, table.path)
		}
	}
	e.mu.Unlock()
	for _, path := range unlink {
		_ = os.Remove(path)
	}
	return nil
}

// Get resolves the latest committed value for key.
func (e *Engine) Get(key []byte) ([]byte, bool, error) {
	e.mu.RLock()
	if e.closed {
		e.mu.RUnlock()
		return nil, false, ErrClosed
	}
	var best Entry
	found := false
	consider := func(entry Entry) {
		if !found || entry.Seq > best.Seq {
			best = entry
			found = true
		}
	}
	if entry, ok := e.mem.latestAt(key, e.seq); ok {
		consider(entry)
	}
	for _, job := range e.frozen {
		if entry, ok := job.mem.latestAt(key, e.seq); ok {
			consider(entry)
		}
	}
	pinned := make([]*SSTable, 0)
	for _, level := range e.levels {
		for _, table := range level {
			table.refs++
			pinned = append(pinned, table)
		}
	}
	e.mu.RUnlock()

	defer func() { _ = e.unpinTables(pinned) }()
	for _, table := range pinned {
		if entry, ok := table.lookupAt(key, e.seq); ok {
			consider(entry)
		}
	}
	if !found || best.Kind == KindDelete {
		return nil, false, nil
	}
	return append([]byte(nil), best.Value...), true, nil
}

// Dump returns the full latest committed key/value map through the same
// snapshot merge path used by backups.
func (e *Engine) Dump() (map[string][]byte, error) {
	snapshot, err := e.Snapshot()
	if err != nil {
		return nil, err
	}
	defer snapshot.Close()
	return snapshot.DumpLive()
}

// Flush synchronously freezes the active memtable and waits for all queued
// flush generations to be installed as L0 SSTs.
func (e *Engine) Flush() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return ErrClosed
	}
	job, err := e.freezeActiveLocked()
	e.mu.Unlock()
	if err != nil {
		return err
	}
	if job == nil {
		return nil
	}
	<-job.done
	return job.err
}

// Stats returns a consistent counters snapshot.
func (e *Engine) Stats() Stats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	stats := Stats{
		Seq:                   e.seq,
		FilesByLevel:          make([]int, len(e.levels)),
		LogicalBytes:          e.logicalBytes,
		Compactions:           e.compactions,
		CompactionInputBytes:  e.compactionInputBytes,
		CompactionOutputBytes: e.compactionOutputBytes,
		CompactionDuration:    e.compactionDuration,
		Flushes:               e.flushes,
		BackupCount:           e.backupCount,
		BackgroundErrors:      e.bgErrors,
		LastBackgroundError:   e.lastBGError,
	}
	for level, tables := range e.levels {
		stats.FilesByLevel[level] = len(tables)
		stats.Files += len(tables)
		for _, table := range tables {
			stats.PhysicalBytes += table.size
			if table.refs > 0 {
				stats.PinnedTables++
				stats.PinnedBytes += table.size
			}
		}
	}
	return stats
}

// Close stops background work, drains flushes and closes the active WAL.
// Open snapshots should be closed by the caller first; pinned files remain on
// disk until their snapshots release them.
func (e *Engine) Close() error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	cancel := e.bgCancel
	e.mu.Unlock()

	if cancel != nil {
		cancel()
		e.bgWG.Wait()
	}
	close(e.flushStop)
	e.flushWG.Wait()

	e.mu.Lock()
	walErr := e.wal.syncClose()
	e.wal = nil
	e.mu.Unlock()
	return walErr
}

func (e *Engine) logf(format string, args ...any) {
	if e.opts.Logger != nil {
		e.opts.Logger("lsm: " + fmt.Sprintf(format, args...))
	}
}
