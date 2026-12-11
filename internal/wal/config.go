package wal

import (
	"fmt"
	"path/filepath"
	"time"
)

const (
	// DefaultHotTier is the fast write tier created by OpenLocal.
	DefaultHotTier = "hot"
	// DefaultColdTier is the lower-cost migration target created by OpenLocal.
	DefaultColdTier = "cold"

	defaultMaxSegmentBytes = 32 << 20
)

// Config describes a WAL catalog directory and its storage tiers.
type Config struct {
	// MetaDir holds manifest.json and other WAL metadata.
	MetaDir string
	// Tiers maps stable tier names to storage implementations.
	Tiers map[string]Tier
	// WriteTier is the tier used by newly created segments.
	WriteTier string
	// MaxSegmentBytes rotates the active segment after an append crosses it.
	MaxSegmentBytes int64
	// SyncEachAppend fsyncs every append before Append returns.
	SyncEachAppend bool
	// Now is injected by tests; production uses time.Now.
	Now func() time.Time
}

func (c Config) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now().UTC()
}

func (c Config) validate() error {
	if c.MetaDir == "" {
		return fmt.Errorf("%w: MetaDir is required", ErrInvalidConfig)
	}
	if len(c.Tiers) == 0 {
		return fmt.Errorf("%w: at least one tier is required", ErrInvalidConfig)
	}
	if c.WriteTier == "" {
		return fmt.Errorf("%w: WriteTier is required", ErrInvalidConfig)
	}
	if _, ok := c.Tiers[c.WriteTier]; !ok {
		return fmt.Errorf("%w: write tier %q is not registered", ErrInvalidConfig, c.WriteTier)
	}
	if c.MaxSegmentBytes <= 0 {
		c.MaxSegmentBytes = defaultMaxSegmentBytes
	}
	return nil
}

// OpenLocal creates a two-tier local WAL under dir: dir/manifest.json and
// dir/tiers/{hot,cold}. The hot tier is the initial write tier.
func OpenLocal(dir string, maxSegmentBytes int64, syncEachAppend bool) (*WAL, error) {
	hot, err := NewFSTier(DefaultHotTier, filepath.Join(dir, "tiers", DefaultHotTier))
	if err != nil {
		return nil, err
	}
	cold, err := NewFSTier(DefaultColdTier, filepath.Join(dir, "tiers", DefaultColdTier))
	if err != nil {
		return nil, err
	}
	cfg := Config{
		MetaDir:         dir,
		Tiers:           map[string]Tier{DefaultHotTier: hot, DefaultColdTier: cold},
		WriteTier:       DefaultHotTier,
		MaxSegmentBytes: maxSegmentBytes,
		SyncEachAppend:  syncEachAppend,
	}
	return Open(cfg)
}

// SegmentName returns the stable on-disk name for a segment ID.
func SegmentName(segmentID uint64) string {
	return fmt.Sprintf("segment-%012d.wal", segmentID)
}
