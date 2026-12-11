package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Flush rotates the active memtable and waits for all immutable memtables to
// become committed segments.
func (db *DB) Flush() error {
	db.writeMu.Lock()
	if _, err := db.rotateActiveLocked(); err != nil {
		db.writeMu.Unlock()
		return err
	}
	db.writeMu.Unlock()
	return db.flushAllImmutable()
}

func (db *DB) flushAllImmutable() error {
	db.flushMu.Lock()
	defer db.flushMu.Unlock()
	for {
		db.memMu.RLock()
		if len(db.immutable) == 0 {
			db.memMu.RUnlock()
			return nil
		}
		mt := db.immutable[0]
		db.memMu.RUnlock()
		if err := db.flushMemTable(mt); err != nil {
			return err
		}
		db.memMu.Lock()
		if len(db.immutable) > 0 && db.immutable[0] == mt {
			db.immutable = db.immutable[1:]
		} else {
			for i, candidate := range db.immutable {
				if candidate == mt {
					db.immutable = append(db.immutable[:i], db.immutable[i+1:]...)
					break
				}
			}
		}
		db.memMu.Unlock()
	}
}

func (db *DB) flushMemTable(mt *MemTable) error {
	entries := mt.SortedEntries()
	if len(entries) == 0 {
		if path := mt.WALPath(); path != "" {
			_ = os.Remove(path)
			_ = fsyncDir(db.dir)
		}
		return nil
	}
	id := db.segmentID.Add(1)
	final := filepath.Join(db.dir, fmt.Sprintf("segment-%012d.seg", id))
	tmp := final + ".tmp"
	db.markStaging(tmp)
	db.markStaging(final)
	writer, err := CreateSegment(tmp, id, db.cfg.IndexInterval)
	if err != nil {
		db.unmarkStaging(tmp)
		db.unmarkStaging(final)
		return err
	}
	for _, entry := range entries {
		if err := writer.Add(entry); err != nil {
			writer.Abort()
			db.unmarkStaging(tmp)
			db.unmarkStaging(final)
			return err
		}
	}
	info, err := writer.Finish()
	if err != nil {
		writer.Abort()
		db.unmarkStaging(tmp)
		db.unmarkStaging(final)
		return err
	}
	if err := os.Rename(tmp, final); err != nil {
		_ = os.Remove(tmp)
		db.unmarkStaging(tmp)
		db.unmarkStaging(final)
		return err
	}
	if db.cfg.ManifestFileSync {
		if err := fsyncDir(db.dir); err != nil {
			db.unmarkStaging(tmp)
			db.unmarkStaging(final)
			return err
		}
	}
	db.unmarkStaging(tmp)
	// Keep final marked until the manifest and Version pointer are published.

	meta := SegmentMeta{
		ID:        id,
		FileName:  filepath.Base(final),
		Size:      info.Size,
		Count:     info.Count,
		MinKey:    info.MinKey,
		MaxKey:    info.MaxKey,
		MinSeq:    info.MinSeq,
		MaxSeq:    info.MaxSeq,
		Kind:      "flush",
		SHA256:    info.SHA256,
		CreatedAt: time.Now().UTC(),
	}

	db.commitMu.Lock()
	db.data.Version++
	db.data.Segments = append(db.data.Segments, meta)
	db.data.NextSegmentID = id
	if err := SaveManifest(db.dir, db.data, db.cfg.ManifestFileSync); err != nil {
		db.commitMu.Unlock()
		db.unmarkStaging(tmp)
		db.unmarkStaging(final)
		return err
	}
	versionID := db.data.Version
	db.current.Store(db.current.Load().WithAdded(versionID, meta))
	db.commitMu.Unlock()
	db.unmarkStaging(tmp)
	db.unmarkStaging(final)

	db.flushCount.Add(1)
	if path := mt.WALPath(); path != "" {
		if err := removeFileAndDirSync(path); err != nil {
			return err
		}
	}
	db.signalBackground()
	return nil
}

func (db *DB) backgroundLoop() {
	defer db.bgWg.Done()
	ticker := time.NewTicker(db.cfg.CompactionInterval)
	defer ticker.Stop()
	for {
		select {
		case <-db.stop:
			return
		case <-db.wake:
			_ = db.flushAllImmutable()
			db.maybeCompact()
		case <-ticker.C:
			_ = db.flushAllImmutable()
			db.maybeCompact()
		}
	}
}
