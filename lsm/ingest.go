package lsm

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

// IngestOrderedSource streams an externally prepared ordered key stream into a
// new immutable segment and atomically publishes it to the current version.
// Point writes and compaction continue concurrently.
func (db *DB) IngestOrderedSource(ctx context.Context, source Source, opts IngestOptions) (IngestResult, error) {
	if db.closed.Load() {
		return IngestResult{}, ErrClosed
	}
	if source == nil {
		return IngestResult{}, fmt.Errorf("lsm: nil ingest source")
	}
	db.ingestMu.Lock()
	defer db.ingestMu.Unlock()

	if opts.ID != "" {
		db.commitMu.Lock()
		record, exists := db.data.Ingests[opts.ID]
		db.commitMu.Unlock()
		if exists {
			db.ingestReused.Add(1)
			result := IngestResult{ID: opts.ID, SegmentID: record.SegmentID, Seq: record.Seq, Reused: true}
			for _, meta := range db.data.Segments {
				if meta.ID == record.SegmentID {
					result.Keys = int(meta.Count)
					result.SegmentBytes = meta.Size
					break
				}
			}
			return result, nil
		}
	}
	db.ingestAttempts.Add(1)
	started := time.Now()

	// The batch receives one global sequence at ingestion start. Every record
	// in this segment inherits it; later point writes receive larger sequences
	// and win overlapping keys, while earlier writes lose to the batch.
	ingestSeq := db.seq.Add(1)
	segmentID := db.segmentID.Add(1)
	interval := opts.IndexInterval
	if interval <= 0 {
		interval = db.cfg.IndexInterval
	}
	finalPath := filepath.Join(db.dir, fmt.Sprintf("segment-%012d.seg", segmentID))
	tmpPath := finalPath + ".tmp"
	db.markStaging(tmpPath)
	db.markStaging(finalPath)

	writer, err := CreateSegment(tmpPath, segmentID, interval)
	if err != nil {
		db.unmarkStaging(tmpPath)
		db.unmarkStaging(finalPath)
		return IngestResult{}, err
	}

	var pending *Record
	keys := 0
	var logicalBytes int64
	cleanup := func() {
		writer.Abort()
		db.unmarkStaging(tmpPath)
		db.unmarkStaging(finalPath)
		_ = os.Remove(finalPath)
	}

	flushPending := func() error {
		if pending == nil {
			return nil
		}
		entry := Entry{
			Key:       pending.Key,
			Value:     pending.Value,
			Seq:       ingestSeq,
			Tombstone: pending.Tombstone,
		}
		if err := writer.Add(entry); err != nil {
			return err
		}
		keys++
		logicalBytes += int64(len(pending.Key) + len(pending.Value))
		pending = nil
		return nil
	}

	sourceClosed := false
	defer func() {
		if !sourceClosed {
			_ = source.Close()
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			cleanup()
			return IngestResult{}, err
		}
		record, err := source.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			cleanup()
			return IngestResult{}, err
		}
		recordCopy := Record{
			Key:       append([]byte(nil), record.Key...),
			Value:     append([]byte(nil), record.Value...),
			Tombstone: record.Tombstone,
		}
		if pending != nil && bytes.Equal(pending.Key, recordCopy.Key) {
			if !opts.CoalesceDuplicates {
				cleanup()
				return IngestResult{}, fmt.Errorf("%w: %q", ErrDuplicateKey, recordCopy.Key)
			}
			pending = &recordCopy
			continue
		}
		if err := flushPending(); err != nil {
			cleanup()
			return IngestResult{}, err
		}
		pending = &recordCopy
	}
	if err := flushPending(); err != nil {
		cleanup()
		return IngestResult{}, err
	}
	if err := source.Close(); err != nil {
		sourceClosed = true
		cleanup()
		return IngestResult{}, err
	}
	sourceClosed = true

	info, err := writer.Finish()
	if err != nil {
		cleanup()
		return IngestResult{}, err
	}
	if err := os.Rename(tmpPath, finalPath); err != nil {
		_ = os.Remove(tmpPath)
		db.unmarkStaging(tmpPath)
		db.unmarkStaging(finalPath)
		return IngestResult{}, err
	}
	if db.cfg.ManifestFileSync {
		if err := fsyncDir(db.dir); err != nil {
			_ = os.Remove(finalPath)
			db.unmarkStaging(tmpPath)
			db.unmarkStaging(finalPath)
			return IngestResult{}, err
		}
	}
	db.unmarkStaging(tmpPath)
	// finalPath remains classified as active staging until the manifest commit
	// and atomic Version pointer publication complete.

	meta := SegmentMeta{
		ID:        segmentID,
		FileName:  filepath.Base(finalPath),
		Size:      info.Size,
		Count:     info.Count,
		MinKey:    info.MinKey,
		MaxKey:    info.MaxKey,
		MinSeq:    info.MinSeq,
		MaxSeq:    info.MaxSeq,
		Kind:      "ingest",
		IngestID:  opts.ID,
		SHA256:    info.SHA256,
		CreatedAt: time.Now().UTC(),
	}

	db.commitMu.Lock()
	if opts.ID != "" {
		if existing, ok := db.data.Ingests[opts.ID]; ok {
			db.commitMu.Unlock()
			_ = os.Remove(finalPath)
			db.unmarkStaging(tmpPath)
			db.unmarkStaging(finalPath)
			db.ingestReused.Add(1)
			return IngestResult{ID: opts.ID, SegmentID: existing.SegmentID, Seq: existing.Seq, Reused: true}, nil
		}
	}
	db.data.Version++
	db.data.Segments = append(db.data.Segments, meta)
	db.data.NextSegmentID = segmentID
	if opts.ID != "" {
		db.data.Ingests[opts.ID] = IngestRecord{
			ID:          opts.ID,
			SegmentID:   segmentID,
			Seq:         ingestSeq,
			CommittedAt: time.Now().UTC(),
		}
	}
	if err := SaveManifest(db.dir, db.data, db.cfg.ManifestFileSync); err != nil {
		db.commitMu.Unlock()
		_ = os.Remove(finalPath)
		db.unmarkStaging(tmpPath)
		db.unmarkStaging(finalPath)
		return IngestResult{}, err
	}
	versionID := db.data.Version
	db.current.Store(db.current.Load().WithAdded(versionID, meta))
	db.commitMu.Unlock()
	db.unmarkStaging(tmpPath)
	db.unmarkStaging(finalPath)

	db.ingestCommitted.Add(1)
	db.signalBackground()
	return IngestResult{
		ID:           opts.ID,
		SegmentID:    segmentID,
		Seq:          ingestSeq,
		Keys:         keys,
		LogicalBytes: logicalBytes,
		SegmentBytes: info.Size,
		Reused:       false,
		Elapsed:      time.Since(started),
	}, nil
}
