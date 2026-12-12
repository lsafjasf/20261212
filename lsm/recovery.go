package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type recoveredRequest struct {
	fp  [32]byte
	seq uint64
}

func (db *DB) recover() error {
	if err := db.recoverTables(); err != nil {
		return err
	}
	if err := db.recoverWALFiles(); err != nil {
		return err
	}
	db.resident.Store(db.active.size())
	db.memMu.Lock()
	db.indexBytes = int64(len(db.requests) * 160)
	for id := range db.requests {
		db.indexBytes += int64(len(id))
	}
	db.memMu.Unlock()
	db.recoveries.Add(1)
	return nil
}

func (db *DB) recoverTables() error {
	paths, err := filepath.Glob(filepath.Join(db.dir, "sst-*.sst"))
	if err != nil {
		return err
	}
	recovered := make(map[string]recoveredRequest)
	var maxSeq uint64
	for _, path := range paths {
		id, err := parseFileID(filepath.Base(path), "sst-", ".sst")
		if err != nil {
			return err
		}
		tbl, err := openTable(path)
		if err != nil {
			return err
		}
		tbl.ID = id
		tbl.Level = 0
		if err := scanTable(tbl, func(r record) error {
			if r.Seq > maxSeq {
				maxSeq = r.Seq
			}
			db.observeRecovered(recovered, r)
			return nil
		}); err != nil {
			return err
		}
		db.tables = append(db.tables, tbl)
		if id > db.tableID {
			db.tableID = id
		}
	}
	sortedTables(db.tables)
	db.nextSeq.Store(maxSeq)
	db.installRecovered(recovered)
	return nil
}

func (db *DB) recoverWALFiles() error {
	paths, err := filepath.Glob(filepath.Join(db.dir, "wal-*.log"))
	if err != nil {
		return err
	}
	recovered := make(map[string]recoveredRequest)
	for id, entry := range db.requests {
		recovered[id] = recoveredRequest{fp: entry.fingerprint, seq: entry.seq.Load()}
	}

	for _, path := range paths {
		id, err := parseFileID(filepath.Base(path), "wal-", ".log")
		if err != nil {
			return err
		}
		if id > db.walID {
			db.walID = id
		}
		info, err := replayWAL(path, db.cfg.MaxRecordBytes+64, func(r record) error {
			if r.Seq > db.nextSeq.Load() {
				db.nextSeq.Store(r.Seq)
			}
			prev, seen := recovered[r.RequestID]
			fp := fingerprint(WriteRequest{
				RequestID: r.RequestID,
				Key:       r.Key,
				Value:     r.Value,
				Delete:    r.Tombstone,
			})
			if seen && prev.seq >= r.Seq {
				return nil
			}
			recovered[r.RequestID] = recoveredRequest{fp: fp, seq: r.Seq}
			db.active.put(r)
			if db.active.size() >= db.cfg.MemTableBytes {
				return db.flushRecovered()
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("lsm: replay %s: %w", path, err)
		}
		if info.Torn > 0 {
			db.tornWALRecords.Add(uint64(info.Torn))
		}
		db.legacyWAL = append(db.legacyWAL, path)
	}
	db.installRecovered(recovered)
	db.resident.Store(db.active.size())
	if db.active.len() == 0 {
		for _, path := range db.legacyWAL {
			_ = os.Remove(path)
		}
		db.legacyWAL = nil
	}
	return nil
}

func (db *DB) observeRecovered(seen map[string]recoveredRequest, r record) {
	fp := fingerprint(WriteRequest{
		RequestID: r.RequestID,
		Key:       r.Key,
		Value:     r.Value,
		Delete:    r.Tombstone,
	})
	prev, ok := seen[r.RequestID]
	if !ok || r.Seq > prev.seq {
		seen[r.RequestID] = recoveredRequest{fp: fp, seq: r.Seq}
	}
}

func (db *DB) installRecovered(seen map[string]recoveredRequest) {
	for id, state := range seen {
		if old := db.requests[id]; old != nil && old.seq.Load() >= state.seq {
			continue
		}
		entry := &requestEntry{
			id:          id,
			fingerprint: state.fp,
			indexCost:   int64(len(id) + 160),
			done:        make(chan struct{}),
		}
		entry.seq.Store(state.seq)
		entry.stage.Store(int32(stageApplied))
		close(entry.done)
		db.requests[id] = entry
	}
	db.persisted.Store(uint64(len(db.requests)))
}

func (db *DB) flushRecovered() error {
	if db.active.len() == 0 {
		return nil
	}
	records := db.active.snapshot()
	db.tableID++
	tbl, err := writeTable(db.dir, db.tableID, 0, records)
	if err != nil {
		return err
	}
	db.tables = append(db.tables, tbl)
	sortedTables(db.tables)
	db.resident.Store(0)
	db.active = newMemTable()
	db.flushes.Add(1)
	return nil
}

func parseFileID(name, prefix, suffix string) (uint64, error) {
	if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
		return 0, fmt.Errorf("lsm: unexpected file name %q", name)
	}
	raw := strings.TrimSuffix(strings.TrimPrefix(name, prefix), suffix)
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, err
	}
	return id, nil
}
