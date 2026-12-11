package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// CompactReport describes one compaction run.
type CompactReport struct {
	InputSegments int
	InputKeys     int64
	InputBytes    int64
	OutputKeys    int
	OutputBytes   int64
	Elapsed       time.Duration
}

// CompactAll flushes memtables and merges every current segment into one
// sorted segment. Sequence arbitration and tombstones are preserved.
func (db *DB) CompactAll() (CompactReport, error) {
	db.compactionMu.Lock()
	defer db.compactionMu.Unlock()
	return db.runCompaction()
}

func (db *DB) maybeCompact() {
	if !db.compactionMu.TryLock() {
		return
	}
	defer db.compactionMu.Unlock()
	if len(db.current.Load().Segments()) >= db.cfg.CompactSegments {
		_, _ = db.runCompaction()
	}
}

func (db *DB) runCompaction() (CompactReport, error) {
	started := time.Now()
	if err := db.Flush(); err != nil {
		return CompactReport{}, err
	}
	version := db.current.Load()
	inputs := append([]*SegmentMeta(nil), version.Segments()...)
	report := CompactReport{InputSegments: len(inputs)}
	if len(inputs) == 0 {
		return report, nil
	}
	inputSet := make(map[uint64]struct{}, len(inputs))
	iterators := make([]EntryIterator, 0, len(inputs))
	opened := make([]*SegmentReader, 0, len(inputs))
	for _, meta := range inputs {
		inputSet[meta.ID] = struct{}{}
		report.InputKeys += int64(meta.Count)
		report.InputBytes += meta.Size
		reader, err := OpenSegment(meta.Path(db.dir), *meta)
		if err != nil {
			for _, r := range opened {
				_ = r.Close()
			}
			return report, err
		}
		opened = append(opened, reader)
		iterators = append(iterators, reader.Iterator())
	}
	latest, err := NewLatestIterator(iterators...)
	if err != nil {
		for _, r := range opened {
			_ = r.Close()
		}
		return report, err
	}

	outputID := db.segmentID.Add(1)
	finalPath := filepath.Join(db.dir, fmt.Sprintf("segment-%012d.seg", outputID))
	tmpPath := finalPath + ".tmp"
	db.markStaging(tmpPath)
	db.markStaging(finalPath)
	defer func() {
		db.unmarkStaging(tmpPath)
		db.unmarkStaging(finalPath)
	}()
	writer, err := CreateSegment(tmpPath, outputID, db.cfg.IndexInterval)
	if err != nil {
		_ = latest.Close()
		for _, r := range opened {
			_ = r.Close()
		}
		db.unmarkStaging(tmpPath)
		return report, err
	}
	for {
		entry, ok, err := latest.Next()
		if err != nil {
			writer.Abort()
			_ = latest.Close()
			for _, r := range opened {
				_ = r.Close()
			}
			db.unmarkStaging(tmpPath)
			return report, err
		}
		if !ok {
			break
		}
		if err := writer.Add(entry); err != nil {
			writer.Abort()
			_ = latest.Close()
			for _, r := range opened {
				_ = r.Close()
			}
			db.unmarkStaging(tmpPath)
			return report, err
		}
		report.OutputKeys++
	}
	if err := latest.Close(); err != nil {
		writer.Abort()
		for _, r := range opened {
			_ = r.Close()
		}
		db.unmarkStaging(tmpPath)
		return report, err
	}
	for _, r := range opened {
		_ = r.Close()
	}
	info, err := writer.Finish()
	if err != nil {
		writer.Abort()
		db.unmarkStaging(tmpPath)
		return report, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		db.unmarkStaging(tmpPath)
		return report, err
	}
	if db.cfg.ManifestFileSync {
		if err := fsyncDir(db.dir); err != nil {
			_ = os.Remove(finalPath)
			db.unmarkStaging(tmpPath)
			return report, err
		}
	}
	db.unmarkStaging(tmpPath)
	report.OutputBytes = info.Size

	outMeta := SegmentMeta{
		ID:        outputID,
		FileName:  filepath.Base(finalPath),
		Size:      info.Size,
		Count:     info.Count,
		MinKey:    info.MinKey,
		MaxKey:    info.MaxKey,
		MinSeq:    info.MinSeq,
		MaxSeq:    info.MaxSeq,
		Kind:      "compact",
		CreatedAt: time.Now().UTC(),
	}

	db.commitMu.Lock()
	remaining := make([]SegmentMeta, 0, len(db.data.Segments)-len(inputs)+1)
	for _, meta := range db.data.Segments {
		if _, removed := inputSet[meta.ID]; removed {
			continue
		}
		remaining = append(remaining, meta)
	}
	remaining = append(remaining, outMeta)
	db.data.Segments = remaining
	db.data.Version++
	db.data.NextSegmentID = outputID
	if err := SaveManifest(db.dir, db.data, db.cfg.ManifestFileSync); err != nil {
		db.commitMu.Unlock()
		return report, err
	}
	versionID := db.data.Version
	current := db.current.Load()
	db.current.Store(current.WithReplaced(versionID, inputSet, []SegmentMeta{outMeta}))
	db.commitMu.Unlock()

	// Wait for point reads already using old versions/readers before closing
	// cached handles and unlinking input files.
	db.readGate.Lock()
	db.readerMu.Lock()
	for _, meta := range inputs {
		if reader, ok := db.readers[meta.ID]; ok {
			_ = reader.Close()
			delete(db.readers, meta.ID)
		}
	}
	db.readerMu.Unlock()
	for _, meta := range inputs {
		_ = os.Remove(meta.Path(db.dir))
	}
	_ = fsyncDir(db.dir)
	db.readGate.Unlock()

	db.compactCount.Add(1)
	report.Elapsed = time.Since(started)
	db.signalBackground()
	return report, nil
}
