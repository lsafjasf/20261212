package lsm

import (
	"os"
)

// flushActive writes the current memtable to an immutable sorted table. It is
// called by the single writer, so no new records can race the snapshot.
func (db *DB) flushActive() error {
	db.stateMu.RLock()
	active := db.active
	db.stateMu.RUnlock()
	if active.len() == 0 {
		return db.removeObsoleteWALs()
	}
	records := active.snapshot()
	db.tableID++
	tbl, err := writeTable(db.dir, db.tableID, 0, records)
	if err != nil {
		return err
	}

	db.stateMu.Lock()
	db.tables = append(db.tables, tbl)
	sortedTables(db.tables)
	db.active = newMemTable()
	db.resident.Add(-active.size())
	db.stateMu.Unlock()
	db.flushes.Add(1)
	return db.removeObsoleteWALs()
}

func (db *DB) removeObsoleteWALs() error {
	db.stateMu.Lock()
	var paths []string
	if db.activeWAL != nil {
		paths = append(paths, db.activeWAL.path)
		if err := db.activeWAL.close(); err != nil {
			db.stateMu.Unlock()
			return err
		}
		db.activeWAL = nil
	}
	paths = append(paths, db.legacyWAL...)
	db.legacyWAL = nil
	db.stateMu.Unlock()

	for _, path := range paths {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	if len(paths) > 0 {
		return syncDir(db.dir)
	}
	return nil
}
