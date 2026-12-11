package wal

import (
	"errors"
	"fmt"
	"time"
)

// SwitchReport measures the metadata/routing cutover. It excludes background
// data copying because sealed segments are migrated independently.
type SwitchReport struct {
	FromTier string
	ToTier   string
	Epoch    uint64
	Cutover  time.Duration
	Rotated  bool
}

// Append durably appends one record and returns its global sequence number.
// The WAL mutex serializes sequence assignment and frame writes.
func (w *WAL) Append(payload []byte) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return 0, ErrClosed
	}
	if w.active == nil {
		return 0, errors.New("wal: active segment is not open")
	}

	seq := w.manifest.NextSeq
	rec := Record{SegmentID: w.activeID, Seq: seq, Payload: payload}
	if err := w.active.append(rec); err != nil {
		return seq, err
	}
	w.manifest.NextSeq = seq + 1
	_, info := w.manifest.find(w.activeID)
	info.EndSeq = seq
	info.RecordCount = uint64(w.active.recordCount)
	info.Size = w.active.sizeBytes()
	info.UpdatedAt = w.cfg.now()

	if w.active.sizeBytes() >= w.cfg.MaxSegmentBytes {
		if err := w.rotateToTierLocked(w.manifest.WriteTier); err != nil {
			w.closed = true
			return seq, err
		}
	}
	return seq, nil
}

// Rotate seals the active segment and creates a new active segment in the
// current write tier. Concurrent Append calls are serialized.
func (w *WAL) Rotate() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if err := w.rotateToTierLocked(w.manifest.WriteTier); err != nil {
		w.closed = true
		return err
	}
	return nil
}

// SwitchWriteTier performs an online routing cutover. The current segment is
// sealed at its old tier and the replacement active segment is created in
// target. Appends are not rejected; the only blocking work is a segment close,
// checksum, atomic catalog replacement, and new file creation.
func (w *WAL) SwitchWriteTier(target string) (SwitchReport, error) {
	started := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return SwitchReport{}, ErrClosed
	}
	if _, err := w.tier(target); err != nil {
		return SwitchReport{}, err
	}
	from := w.manifest.WriteTier
	w.manifest.WriteTier = target
	w.manifest.Epoch++

	rotated := w.active != nil
	if err := w.rotateToTierLocked(target); err != nil {
		w.closed = true
		return SwitchReport{FromTier: from, ToTier: target, Epoch: w.manifest.Epoch,
			Cutover: time.Since(started), Rotated: rotated}, err
	}
	return SwitchReport{
		FromTier: from,
		ToTier:   target,
		Epoch:    w.manifest.Epoch,
		Cutover:  time.Since(started),
		Rotated:  rotated,
	}, nil
}

// Close seals and catalogs the active segment and releases files.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	if err := w.sealActiveLocked(); err != nil {
		w.closed = true
		return err
	}
	if err := SaveManifest(w.cfg.MetaDir, w.manifest); err != nil {
		w.closed = true
		return err
	}
	w.closed = true
	return nil
}

// sealActiveLocked fsyncs/closes the active writer, hashes the sealed file,
// and updates its catalog entry. The catalog is not persisted here.
func (w *WAL) sealActiveLocked() error {
	if w.active == nil {
		return nil
	}
	old := w.active
	_, info := w.manifest.find(w.activeID)
	if info == nil {
		w.active = nil
		_ = old.close()
		return fmt.Errorf("wal: catalog missing active segment %d", w.activeID)
	}
	if err := old.close(); err != nil {
		w.active = nil
		return err
	}
	tier, err := w.tier(info.Tier)
	if err != nil {
		w.active = nil
		return err
	}
	digest, size, err := hashTierFile(tier, info.Name)
	if err != nil {
		w.active = nil
		return fmt.Errorf("wal: hash sealed segment %s: %w", info.Name, err)
	}
	info.State = SegmentSealed
	info.StartSeq = old.startSeq
	info.EndSeq = old.lastSeq
	info.RecordCount = uint64(old.recordCount)
	info.Size = size
	info.SHA256 = digest
	info.SealedAt = w.cfg.now()
	info.UpdatedAt = w.cfg.now()
	w.active = nil
	return nil
}

// rotateToTierLocked seals the current segment and opens a replacement in the
// requested tier. The manifest write includes both state transitions.
func (w *WAL) rotateToTierLocked(target string) error {
	if w.active == nil {
		return errors.New("wal: cannot rotate without an active segment")
	}
	if _, err := w.tier(target); err != nil {
		return err
	}
	if err := w.sealActiveLocked(); err != nil {
		return err
	}
	info, err := w.addActiveManifestLocked(target)
	if err != nil {
		return err
	}
	if err := SaveManifest(w.cfg.MetaDir, w.manifest); err != nil {
		return err
	}
	tier, err := w.tier(target)
	if err != nil {
		return err
	}
	writer, err := newSegmentWriter(tier, *info, w.cfg.SyncEachAppend)
	if err != nil {
		return err
	}
	w.active = writer
	w.activeID = info.ID
	return nil
}
