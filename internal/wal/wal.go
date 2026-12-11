package wal

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	DefaultSegmentBytes  int64 = 64 << 20
	DefaultMaxBatchBytes       = 16 << 20
)

// Options controls durability, sizing, and startup layout selection.
type Options struct {
	SegmentBytes  int64
	MaxBatchBytes int

	// Layout selects the active write layout. LayoutAuto preserves the layout
	// found during recovery and uses V2 for a brand-new WAL. An explicit V1 or
	// V2 on an existing WAL appends a crash-safe switch record during Open.
	Layout Layout

	// NoRepair disables truncation of an incomplete final record. Replay always
	// reports such damage regardless of this option.
	NoRepair bool

	// NoFsync is intended for deterministic tests and bulk fixture generation.
	// A successful Append is only durable with the default (false) value.
	NoFsync bool
}

// Entry is one application record supplied to AppendBatch.
type Entry struct {
	TxnID   uint64
	Payload []byte
}

// WAL is a durable, append-only log writer.
type WAL struct {
	mu sync.Mutex

	dir             string
	opts            Options
	active          *segmentWriter
	layout          Layout
	nextLSN         uint64
	closed          bool
	failed          error
	lastSegmentBase uint64

	switchCount uint64
	recovery    RecoveryInfo
}

// Status is a point-in-time writer snapshot.
type Status struct {
	Layout        Layout
	NextLSN       uint64
	ActiveSegment string
	ActiveBytes   int64
	SwitchCount   uint64
}

// SwitchResult reports an online record-layout transition.
type SwitchResult struct {
	From    Layout
	To      Layout
	Elapsed time.Duration
}

func applyDefaults(opts *Options) error {
	if opts.SegmentBytes == 0 {
		opts.SegmentBytes = DefaultSegmentBytes
	}
	if opts.SegmentBytes < headerV2+1 {
		return fmt.Errorf("wal: segment size %d is too small", opts.SegmentBytes)
	}
	if opts.MaxBatchBytes == 0 {
		opts.MaxBatchBytes = DefaultMaxBatchBytes
	}
	if opts.MaxBatchBytes < headerV2+1 {
		return fmt.Errorf("wal: max batch size %d is too small", opts.MaxBatchBytes)
	}
	if opts.Layout != LayoutAuto && !opts.Layout.valid() {
		return fmt.Errorf("wal: invalid requested layout %s", opts.Layout)
	}
	return nil
}

// Open recovers the tail, selects the active segment, and optionally performs
// the first layout switch for an upgraded writer.
func Open(dir string, opts Options) (*WAL, error) {
	if dir == "" {
		return nil, errors.New("wal: empty directory")
	}
	if err := applyDefaults(&opts); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}

	outcome, err := scanDirectory(dir, nil, !opts.NoRepair)
	if err != nil {
		return nil, err
	}
	tornTailBytes := int64(0)
	if outcome.damaged {
		if opts.NoRepair {
			return nil, fmt.Errorf("wal: damaged tail in %s: %w", outcome.damagedPath, outcome.damageErr)
		}
		tornTailBytes = outcome.info.TornTailBytes
		if err := truncateTail(outcome.damagedPath, outcome.lastGoodOffset); err != nil {
			return nil, fmt.Errorf("wal: truncate damaged tail: %w", err)
		}
		outcome, err = scanDirectory(dir, nil, false)
		if err != nil {
			return nil, err
		}
		outcome.info.TornTailBytes = tornTailBytes
	}

	w := &WAL{
		dir:      dir,
		opts:     opts,
		layout:   outcome.info.LastLayout,
		nextLSN:  outcome.info.LastLSN + 1,
		recovery: outcome.info,
	}
	if w.layout == LayoutAuto {
		w.layout = LayoutV2
	}
	if w.nextLSN == 0 {
		w.nextLSN = 1
	}

	segments, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	if len(segments) == 0 {
		w.layout = opts.Layout
		if w.layout == LayoutAuto {
			w.layout = LayoutV2
		}
		active, err := createSegment(dir, w.nextLSN)
		if err != nil {
			return nil, err
		}
		w.active = active
		w.lastSegmentBase = w.nextLSN
		return w, nil
	}

	last := segments[len(segments)-1]
	w.lastSegmentBase = last.base
	if last.size >= opts.SegmentBytes {
		if err := w.rotateLocked(w.nextLSN); err != nil {
			return nil, err
		}
	} else {
		active, err := openSegment(last.path, last.size)
		if err != nil {
			return nil, err
		}
		w.active = active
	}

	if opts.Layout != LayoutAuto && opts.Layout != w.layout {
		if _, err := w.switchLayoutLocked(opts.Layout); err != nil {
			w.active.close()
			return nil, err
		}
	}
	return w, nil
}

func (w *WAL) poisonedLocked() error {
	if w.closed {
		return errors.New("wal: closed")
	}
	if w.failed != nil {
		return fmt.Errorf("wal: writer failed permanently: %w", w.failed)
	}
	return nil
}

func (w *WAL) rotationNeededLocked(nextSize int) bool {
	if w.active == nil {
		return true
	}
	if w.active.size == 0 {
		return false
	}
	return w.active.size+int64(nextSize) > w.opts.SegmentBytes
}

func (w *WAL) rotateLocked(base uint64) error {
	if w.active != nil {
		if !w.opts.NoFsync {
			if err := w.active.sync(); err != nil {
				return err
			}
		}
		if err := w.active.close(); err != nil {
			return err
		}
		w.active = nil
	}
	if base <= w.lastSegmentBase {
		if w.lastSegmentBase == ^uint64(0) {
			return errors.New("wal: segment sequence exhausted")
		}
		base = w.lastSegmentBase + 1
	}
	active, err := createSegment(w.dir, base)
	if err != nil {
		return err
	}
	w.active = active
	w.lastSegmentBase = base
	return nil
}

func (w *WAL) appendRecordsLocked(records []Record) error {
	if len(records) == 0 {
		return nil
	}
	if w.active == nil {
		if err := w.rotateLocked(records[0].LSN); err != nil {
			return err
		}
	}

	buf := make([]byte, 0, minInt(w.opts.MaxBatchBytes, 1<<20))
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		if err := w.active.append(buf); err != nil {
			return err
		}
		buf = buf[:0]
		if !w.opts.NoFsync {
			return w.active.sync()
		}
		return nil
	}

	for _, rec := range records {
		size, err := encodedSize(rec)
		if err != nil {
			return err
		}
		if len(buf) > 0 && (len(buf)+size > w.opts.MaxBatchBytes ||
			(w.active.size > 0 && w.active.size+int64(len(buf)+size) > w.opts.SegmentBytes)) {
			if err := flush(); err != nil {
				return err
			}
		}
		if w.rotationNeededLocked(size) {
			if err := flush(); err != nil {
				return err
			}
			if err := w.rotateLocked(rec.LSN); err != nil {
				return err
			}
		}
		start := len(buf)
		if cap(buf) < start+size {
			grown := make([]byte, start, start+size)
			copy(grown, buf)
			buf = grown
		}
		buf = buf[:start+size]
		if _, err := encodeRecord(buf[start:], rec); err != nil {
			return err
		}
		if len(buf) >= w.opts.MaxBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	for _, rec := range records {
		if rec.Kind == KindData && rec.LSN >= w.nextLSN {
			w.nextLSN = rec.LSN + 1
		}
	}
	return nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// Append durably writes one record and returns after fsync.
func (w *WAL) Append(payload []byte) (Record, error) {
	return w.AppendTxn(0, payload)
}

// AppendTxn durably writes one record with an application transaction ID.
func (w *WAL) AppendTxn(txnID uint64, payload []byte) (Record, error) {
	records, err := w.AppendBatch([]Entry{{TxnID: txnID, Payload: payload}})
	if err != nil {
		return Record{}, err
	}
	return records[0], nil
}

// AppendBatch writes all entries under one writer lock. Each fsync boundary
// commits every record written before it; records from the batch are returned
// only after the final sync succeeds.
func (w *WAL) AppendBatch(entries []Entry) ([]Record, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	for _, entry := range entries {
		if len(entry.Payload) > MaxPayloadBytes {
			return nil, fmt.Errorf("wal: payload %d exceeds limit %d", len(entry.Payload), MaxPayloadBytes)
		}
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.poisonedLocked(); err != nil {
		return nil, err
	}

	now := time.Now().UTC()
	records := make([]Record, len(entries))
	for i, entry := range entries {
		records[i] = Record{
			LSN:       w.nextLSN + uint64(i),
			TxnID:     entry.TxnID,
			Kind:      KindData,
			Layout:    w.layout,
			Timestamp: now,
			Payload:   entry.Payload,
		}
	}
	if err := w.appendRecordsLocked(records); err != nil {
		w.failed = err
		return nil, err
	}
	return records, nil
}

// SwitchLayout durably appends a boundary record and makes to the layout for
// all subsequent writes. Existing records are never rewritten.
func (w *WAL) SwitchLayout(to Layout) (SwitchResult, error) {
	if !to.valid() {
		return SwitchResult{}, fmt.Errorf("wal: invalid target layout %s", to)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.poisonedLocked(); err != nil {
		return SwitchResult{}, err
	}
	return w.switchLayoutLocked(to)
}

func (w *WAL) switchLayoutLocked(to Layout) (SwitchResult, error) {
	start := time.Now()
	from := w.layout
	if from == to {
		return SwitchResult{From: from, To: to, Elapsed: time.Since(start)}, nil
	}
	meta := switchMeta{From: from, To: to, PrevLSN: w.nextLSN - 1}
	rec := Record{
		LSN:       w.nextLSN,
		Kind:      KindLayoutSwitch,
		Layout:    to,
		Timestamp: time.Now().UTC(),
		Payload:   encodeSwitchMeta(meta),
	}
	if err := w.appendRecordsLocked([]Record{rec}); err != nil {
		w.failed = err
		return SwitchResult{}, err
	}
	w.layout = to
	w.switchCount++
	w.recovery.LastLayout = to
	w.recovery.SwitchRecords++
	return SwitchResult{From: from, To: to, Elapsed: time.Since(start)}, nil
}

// Sync flushes the active segment.
func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.poisonedLocked(); err != nil {
		return err
	}
	if w.opts.NoFsync {
		return nil
	}
	return w.active.sync()
}

// Status returns a consistent writer snapshot.
func (w *WAL) Status() Status {
	w.mu.Lock()
	defer w.mu.Unlock()
	status := Status{
		Layout:      w.layout,
		NextLSN:     w.nextLSN,
		SwitchCount: w.switchCount,
	}
	if w.active != nil {
		status.ActiveSegment = filepath.Base(w.active.path)
		status.ActiveBytes = w.active.size
	}
	return status
}

// RecoveryInfo returns statistics from the scan performed by Open.
func (w *WAL) RecoveryInfo() RecoveryInfo {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.recovery
}

// Close syncs and closes the active segment. It is idempotent.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.active == nil {
		return nil
	}
	var syncErr error
	if !w.opts.NoFsync {
		syncErr = w.active.sync()
	}
	closeErr := w.active.close()
	w.active = nil
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
