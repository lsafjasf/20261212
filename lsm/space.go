package lsm

import (
	"os"
	"path/filepath"
	"strings"
)

// SpaceReport classifies bytes in the database directory.
type SpaceReport struct {
	LiveBytes     int64
	StagingBytes  int64
	ExtraBytes    int64
	WALBytes      int64
	ManifestBytes int64
	TotalBytes    int64
}

func (db *DB) markStaging(path string) {
	db.stagingMu.Lock()
	db.staging[path] = struct{}{}
	db.stagingMu.Unlock()
}

func (db *DB) unmarkStaging(path string) {
	db.stagingMu.Lock()
	delete(db.staging, path)
	db.stagingMu.Unlock()
}

// TempSpace scans the directory and separates committed data, active segment
// staging, WAL/manifest metadata and unexpected temporary or obsolete bytes.
func (db *DB) TempSpace() SpaceReport {
	report := SpaceReport{}
	version := db.current.Load()
	live := make(map[string]struct{}, len(version.Segments()))
	for _, meta := range version.Segments() {
		live[meta.FileName] = struct{}{}
		report.LiveBytes += meta.Size
	}
	db.stagingMu.RLock()
	staging := make(map[string]struct{}, len(db.staging))
	for path := range db.staging {
		staging[path] = struct{}{}
	}
	db.stagingMu.RUnlock()

	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return report
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		name := entry.Name()
		path := filepath.Join(db.dir, name)
		size := info.Size()
		report.TotalBytes += size
		switch {
		case name == manifestFileName || name == manifestFileName+".tmp":
			report.ManifestBytes += size
		case strings.HasPrefix(name, "wal-") && strings.HasSuffix(name, ".log"):
			report.WALBytes += size
		case filepath.Ext(name) == ".tmp":
			if _, ok := staging[path]; ok {
				report.StagingBytes += size
			} else {
				report.ExtraBytes += size
			}
		case filepath.Ext(name) == ".seg":
			if _, ok := live[name]; !ok {
				if _, ok := staging[path]; ok {
					report.StagingBytes += size
				} else {
					report.ExtraBytes += size
				}
			}
		}
	}
	return report
}
