package wal

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"
)

var migrationTempCounter atomic.Uint64

// MigrateSegment moves one sealed segment to target and atomically repoints
// its catalog entry. The source file is not deleted, so old segments remain
// readable and provide a fallback until explicit retention cleanup.
func (w *WAL) MigrateSegment(ctx context.Context, id uint64, target string, opts MigrationOptions) (SegmentMigrationReport, error) {
	if err := ctx.Err(); err != nil {
		return SegmentMigrationReport{}, err
	}
	targetTier, err := w.tier(target)
	if err != nil {
		return SegmentMigrationReport{}, err
	}

	w.mu.RLock()
	_, initial := w.manifest.find(id)
	w.mu.RUnlock()
	if initial == nil {
		return SegmentMigrationReport{}, fmt.Errorf("%w: %d", ErrSegmentNotFound, id)
	}
	if initial.State == SegmentActive {
		return SegmentMigrationReport{}, fmt.Errorf("%w: segment %d", ErrActiveSegment, id)
	}
	if initial.Tier == target {
		return SegmentMigrationReport{
			SegmentID: id, Name: initial.Name, FromTier: initial.Tier,
			ToTier: target, Bytes: initial.Size,
		}, nil
	}

	lock := w.migrationLock(id)
	lock.Lock()
	defer lock.Unlock()

	w.mu.RLock()
	_, info := w.manifest.find(id)
	w.mu.RUnlock()
	if info == nil {
		return SegmentMigrationReport{}, fmt.Errorf("%w: %d", ErrSegmentNotFound, id)
	}
	if info.State == SegmentActive {
		return SegmentMigrationReport{}, fmt.Errorf("%w: segment %d", ErrActiveSegment, id)
	}
	if info.Tier == target {
		return SegmentMigrationReport{
			SegmentID: id, Name: info.Name, FromTier: info.Tier,
			ToTier: target, Bytes: info.Size,
		}, nil
	}
	source := info.Tier
	sourceTier, err := w.tier(source)
	if err != nil {
		return SegmentMigrationReport{}, err
	}

	limiter := opts.Limiter
	if limiter == nil && opts.RateBytesPerSecond > 0 {
		limiter = NewRateLimiter(opts.RateBytesPerSecond)
	}
	tempName := fmt.Sprintf("%s.migrate-%d.tmp", info.Name, migrationTempCounter.Add(1))
	now := w.cfg.now()

	w.mu.Lock()
	_, current := w.manifest.find(id)
	current.State = SegmentMigrating
	current.SourceTier = source
	current.TargetTier = target
	current.TempName = tempName
	current.UpdatedAt = now
	if err := SaveManifest(w.cfg.MetaDir, w.manifest); err != nil {
		w.mu.Unlock()
		return SegmentMigrationReport{}, err
	}
	w.mu.Unlock()

	report := SegmentMigrationReport{
		SegmentID: id, Name: info.Name, FromTier: source, ToTier: target,
	}
	started := time.Now()

	// A previous attempt may have reached the final rename before catalog
	// commit. Adopt it only after identical size and SHA-256 verification.
	if _, statErr := targetTier.Stat(info.Name); statErr == nil {
		digest, size, hashErr := hashTierFile(targetTier, info.Name)
		if hashErr == nil && digest == info.SHA256 && info.Size > 0 && size == info.Size {
			report.Bytes = size
			report.CopyDuration = time.Since(started)
			catalogDuration, err := w.commitMigrationCatalog(id, target, source)
			report.CatalogDuration = catalogDuration
			report.CutoverDuration = catalogDuration
			report.TotalDuration = time.Since(started)
			if err == nil && opts.Progress != nil {
				opts.Progress(report)
			}
			return report, err
		}
		_ = targetTier.Remove(info.Name)
	}

	copyStart := time.Now()
	sourceDigest, copiedBytes, copyErr := copyTierFile(ctx, sourceTier, info.Name, targetTier, tempName, limiter)
	report.CopyDuration = time.Since(copyStart)
	report.Bytes = copiedBytes
	if copyErr != nil {
		w.rollbackMigration(id, target, tempName)
		return report, copyErr
	}
	if sourceDigest != info.SHA256 || copiedBytes != info.Size {
		_ = targetTier.Remove(tempName)
		w.rollbackMigration(id, target, tempName)
		return report, fmt.Errorf("%w: source digest mismatch for %s", ErrMigrationChecksum, info.Name)
	}

	verifyStart := time.Now()
	destinationDigest, destinationSize, err := hashTierFile(targetTier, tempName)
	report.VerifyDuration = time.Since(verifyStart)
	if err != nil {
		_ = targetTier.Remove(tempName)
		w.rollbackMigration(id, target, tempName)
		return report, err
	}
	if destinationDigest != info.SHA256 || destinationSize != info.Size {
		_ = targetTier.Remove(tempName)
		w.rollbackMigration(id, target, tempName)
		return report, fmt.Errorf("%w: destination digest mismatch for %s", ErrMigrationChecksum, info.Name)
	}

	renameStart := time.Now()
	if err := targetTier.Rename(tempName, info.Name); err != nil {
		report.RenameDuration = time.Since(renameStart)
		w.rollbackMigration(id, target, tempName)
		return report, err
	}
	report.RenameDuration = time.Since(renameStart)
	if err := targetTier.SyncDirectory(); err != nil {
		// The final file is present; Open's reconciliation can commit it.
		return report, err
	}

	catalogDuration, err := w.commitMigrationCatalog(id, target, source)
	report.CatalogDuration = catalogDuration
	report.CutoverDuration = report.RenameDuration + catalogDuration
	report.TotalDuration = time.Since(started)
	if report.CopyDuration > 0 {
		report.ThroughputBps = float64(report.Bytes) / report.CopyDuration.Seconds()
	}
	if err != nil {
		return report, err
	}
	if opts.Progress != nil {
		opts.Progress(report)
	}
	return report, nil
}

func (w *WAL) commitMigrationCatalog(id uint64, target, source string) (time.Duration, error) {
	started := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	_, info := w.manifest.find(id)
	if info == nil {
		return time.Since(started), fmt.Errorf("%w: %d", ErrSegmentNotFound, id)
	}
	info.Tier = target
	info.State = SegmentMigrated
	info.SourceTier = source
	info.TargetTier = target
	info.TempName = ""
	info.UpdatedAt = w.cfg.now()
	if err := SaveManifest(w.cfg.MetaDir, w.manifest); err != nil {
		return time.Since(started), err
	}
	return time.Since(started), nil
}

func (w *WAL) rollbackMigration(id uint64, target, tempName string) {
	if tier, err := w.tier(target); err == nil {
		_ = tier.Remove(tempName)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	_, info := w.manifest.find(id)
	if info == nil || info.State != SegmentMigrating {
		return
	}
	info.State = SegmentSealed
	info.TargetTier = ""
	info.TempName = ""
	info.UpdatedAt = w.cfg.now()
	_ = SaveManifest(w.cfg.MetaDir, w.manifest)
}
