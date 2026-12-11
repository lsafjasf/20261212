package wal

import (
	"fmt"
	"sync"
	"time"
)

// WAL is an append-only sequence of segment files backed by one or more
// storage tiers. The manifest is the sole authority for segment location.
type WAL struct {
	cfg      Config
	mu       sync.RWMutex
	manifest *Manifest
	active   *SegmentWriter
	activeID uint64
	closed   bool

	migrationLocks sync.Map // uint64 -> *sync.Mutex
}

// Open loads or creates the catalog, repairs the active tail, and reconciles
// migrations interrupted by a process crash.
func Open(cfg Config) (*WAL, error) {
	if cfg.MaxSegmentBytes <= 0 {
		cfg.MaxSegmentBytes = defaultMaxSegmentBytes
	}
	if cfg.Now == nil {
		cfg.Now = func() time.Time { return time.Now().UTC() }
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	manifest, err := LoadManifest(cfg.MetaDir)
	if err != nil {
		return nil, err
	}
	if manifest.WriteTier == "" {
		manifest.WriteTier = cfg.WriteTier
	}
	if _, ok := cfg.Tiers[manifest.WriteTier]; !ok {
		return nil, fmt.Errorf("%w: manifest write tier %q", ErrTierNotFound, manifest.WriteTier)
	}

	w := &WAL{cfg: cfg, manifest: manifest}
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.reconcileInterruptedMigrationsLocked(); err != nil {
		return nil, err
	}
	if err := w.recoverActiveLocked(); err != nil {
		return nil, err
	}
	w.rebuildNextSeqLocked()
	if err := SaveManifest(cfg.MetaDir, manifest); err != nil {
		return nil, err
	}
	return w, nil
}

// Catalog returns a deep-ish snapshot safe to use without holding WAL locks.
func (w *WAL) Catalog() Manifest {
	w.mu.RLock()
	defer w.mu.RUnlock()
	out := *w.manifest
	out.Segments = w.manifest.snapshot()
	return out
}

// WriteTier returns the tier used by newly created segments.
func (w *WAL) WriteTier() string {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.manifest.WriteTier
}

func (w *WAL) tier(name string) (Tier, error) {
	tier, ok := w.cfg.Tiers[name]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTierNotFound, name)
	}
	return tier, nil
}

func (w *WAL) rebuildNextSeqLocked() {
	var next uint64
	for i := range w.manifest.Segments {
		info := &w.manifest.Segments[i]
		if info.RecordCount > 0 && info.EndSeq+1 > next {
			next = info.EndSeq + 1
		}
	}
	if w.manifest.NextSeq < next {
		w.manifest.NextSeq = next
	}
}

// reconcileInterruptedMigrationsLocked completes or rolls back a migration
// whose manifest state was persisted but whose process did not finish.
func (w *WAL) reconcileInterruptedMigrationsLocked() error {
	now := w.cfg.now()
	for i := range w.manifest.Segments {
		info := &w.manifest.Segments[i]
		switch info.State {
		case SegmentMigrating:
			if err := w.reconcileMigratingLocked(info, now); err != nil {
				return err
			}
		case SegmentMigrated:
			if err := w.verifyMigratedLocationLocked(info); err != nil {
				return err
			}
		case SegmentActive, SegmentSealed:
			tier, err := w.tier(info.Tier)
			if err != nil {
				return err
			}
			stat, err := tier.Stat(info.Name)
			if err != nil {
				return fmt.Errorf("wal: catalog segment %s: %w", info.Name, err)
			}
			if info.Size > 0 && stat.Size() != info.Size {
				return fmt.Errorf("wal: segment %s size changed: catalog=%d disk=%d",
					info.Name, info.Size, stat.Size())
			}
		}
	}
	return nil
}

func (w *WAL) reconcileMigratingLocked(info *SegmentInfo, now time.Time) error {
	targetName := info.TargetTier
	if targetName == "" {
		targetName = info.Tier
	}
	target, err := w.tier(targetName)
	if err != nil {
		return err
	}

	// The copy and atomic rename may have completed before the catalog commit.
	if _, err := target.Stat(info.Name); err == nil {
		digest, size, hashErr := hashTierFile(target, info.Name)
		if hashErr == nil && digest == info.SHA256 && (info.Size == 0 || size == info.Size) {
			info.Tier = targetName
			info.State = SegmentMigrated
			info.TempName = ""
			info.UpdatedAt = now
			return nil
		}
		// A final file exists but is incomplete/corrupt. Remove it and let
		// the source remain the sole authority.
		_ = target.Remove(info.Name)
	}

	if info.TempName != "" {
		_ = target.Remove(info.TempName)
	}
	sourceTier, err := w.tier(info.Tier)
	if err != nil {
		return err
	}
	if _, err := sourceTier.Stat(info.Name); err != nil {
		return fmt.Errorf("wal: source segment %s is unavailable after interrupted migration: %w",
			info.Name, err)
	}
	info.State = SegmentSealed
	info.SourceTier = info.Tier
	info.TargetTier = ""
	info.TempName = ""
	info.UpdatedAt = now
	return nil
}

func (w *WAL) verifyMigratedLocationLocked(info *SegmentInfo) error {
	tier, err := w.tier(info.Tier)
	if err != nil {
		return err
	}
	if _, err := tier.Stat(info.Name); err == nil {
		return nil
	}
	if info.SourceTier == "" {
		return fmt.Errorf("wal: migrated segment %s missing from %s", info.Name, info.Tier)
	}
	source, err := w.tier(info.SourceTier)
	if err != nil {
		return err
	}
	digest, size, err := hashTierFile(source, info.Name)
	if err != nil {
		return fmt.Errorf("wal: migrated segment %s and source unavailable: %w", info.Name, err)
	}
	if digest != info.SHA256 || (info.Size > 0 && size != info.Size) {
		return fmt.Errorf("wal: source fallback for %s fails checksum", info.Name)
	}
	info.Tier = info.SourceTier
	info.State = SegmentSealed
	info.TargetTier = ""
	info.UpdatedAt = w.cfg.now()
	return nil
}

func (w *WAL) recoverActiveLocked() error {
	var active *SegmentInfo
	for i := range w.manifest.Segments {
		if w.manifest.Segments[i].State == SegmentActive {
			if active != nil {
				return fmt.Errorf("wal: multiple active segments: %d and %d", active.ID, w.manifest.Segments[i].ID)
			}
			active = &w.manifest.Segments[i]
		}
	}
	if active == nil {
		info, err := w.addActiveManifestLocked(w.manifest.WriteTier)
		if err != nil {
			return err
		}
		if err := SaveManifest(w.cfg.MetaDir, w.manifest); err != nil {
			return err
		}
		tier, err := w.tier(info.Tier)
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

	tier, err := w.tier(active.Tier)
	if err != nil {
		return err
	}
	recovery, err := recoverActiveSegment(tier, *active)
	if err != nil {
		return err
	}
	active.RecordCount = uint64(recovery.RecordCount)
	if recovery.RecordCount > 0 {
		active.EndSeq = recovery.LastSeq
	}
	active.Size = recovery.ValidBytes
	active.UpdatedAt = w.cfg.now()
	writer, err := reopenSegmentWriter(tier, *active, w.cfg.SyncEachAppend)
	if err != nil {
		return err
	}
	w.active = writer
	w.activeID = active.ID
	return nil
}

func (w *WAL) addActiveManifestLocked(tierName string) (*SegmentInfo, error) {
	if _, err := w.tier(tierName); err != nil {
		return nil, err
	}
	id := w.manifest.NextSegmentID
	if id == 0 {
		id = 1
	}
	now := w.cfg.now()
	info := SegmentInfo{
		ID:        id,
		Name:      SegmentName(id),
		Tier:      tierName,
		State:     SegmentActive,
		CreatedAt: now,
		UpdatedAt: now,
	}
	w.manifest.Segments = append(w.manifest.Segments, info)
	w.manifest.NextSegmentID = id + 1
	return &w.manifest.Segments[len(w.manifest.Segments)-1], nil
}

func (w *WAL) migrationLock(id uint64) *sync.Mutex {
	actual, _ := w.migrationLocks.LoadOrStore(id, &sync.Mutex{})
	return actual.(*sync.Mutex)
}
