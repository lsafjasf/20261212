package counter

import (
	"context"
	"fmt"
	"time"
)

type MigrationStats struct {
	SnapshotDuration   time.Duration
	CatchUpDuration    time.Duration
	SwitchDuration     time.Duration
	TotalDuration      time.Duration
	GenerationsCopied  int64
	DeltasCopied       int64
	SnapshotBytes      int64
	PeakMigrationBytes int64
}

type Migrator struct {
	source  *Store
	target  *Store
	pending [ShardCount]*Generation
	stats   MigrationStats
}

func NewMigrator(source, target *Store) *Migrator {
	return &Migrator{source: source, target: target}
}

func (m *Migrator) Stats() MigrationStats {
	return m.stats
}

func generationBytes(generation *Generation) int64 {
	if generation == nil {
		return 0
	}
	var total int64
	for key := range generation.Deltas {
		total += int64(len(key)) + 32
	}
	for key, deltas := range generation.Exact {
		total += int64(len(key)) + 32 + int64(len(deltas))*8
	}
	return total
}

func (m *Migrator) pendingBytes() int64 {
	var total int64
	for i := range m.pending {
		total += generationBytes(m.pending[i])
	}
	return total
}

func (m *Migrator) observeMigrationBytes(extra int64) {
	used := m.source.MigrationBytes() + m.pendingBytes() + extra
	if used > m.stats.PeakMigrationBytes {
		m.stats.PeakMigrationBytes = used
	}
}

func (m *Migrator) Snapshot(ctx context.Context) error {
	start := time.Now()
	defer func() {
		m.stats.SnapshotDuration += time.Since(start)
	}()

	for i := uint16(0); i < ShardCount; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		snapshot := m.source.SnapshotShard(i)
		snapshotBytes := int64(len(snapshot.Values)) * 24
		m.stats.SnapshotBytes += snapshotBytes
		m.observeMigrationBytes(snapshotBytes)
		if err := m.target.RestoreSnapshot(snapshot); err != nil {
			return fmt.Errorf("restore shard %d: %w", i, err)
		}
		snapshot.Values = nil
	}
	return nil
}

// Reconcile copies at most one generation per shard. It is safe to call while
// writes continue on the source.
func (m *Migrator) Reconcile(ctx context.Context) error {
	start := time.Now()
	defer func() {
		m.stats.CatchUpDuration += time.Since(start)
	}()
	for i := uint16(0); i < ShardCount; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := m.copyOneGeneration(i); err != nil {
			return err
		}
	}
	m.observeMigrationBytes(0)
	return nil
}

// Drain is called after the gateway has fenced all writers. It copies every
// retained generation and leaves source and target at identical sequences.
func (m *Migrator) Drain(ctx context.Context) error {
	start := time.Now()
	defer func() {
		m.stats.CatchUpDuration += time.Since(start)
	}()
	for i := uint16(0); i < ShardCount; i++ {
		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			copied, err := m.copyOneGeneration(i)
			if err != nil {
				return err
			}
			if !copied {
				break
			}
		}
	}
	m.observeMigrationBytes(0)
	return nil
}

func (m *Migrator) copyOneGeneration(index uint16) (bool, error) {
	generation := m.pending[index]
	if generation == nil {
		next, ok := m.source.SwapDirty(index)
		if !ok {
			return false, nil
		}
		generation = &next
		m.observeMigrationBytes(generationBytes(generation))
	}
	m.observeMigrationBytes(0)
	generationSize := generationBytes(generation)
	if err := m.target.ApplyGeneration(*generation); err != nil {
		// Keep the exact same generation for retry. The target ignores a
		// duplicate generation, which makes an ambiguous ACK safe.
		m.pending[index] = generation
		m.observeMigrationBytes(0)
		return true, fmt.Errorf("apply generation %d on shard %d: %w", generation.ID, index, err)
	}
	m.source.AckExternal(generationSize)
	m.pending[index] = nil
	m.observeMigrationBytes(0)
	m.stats.GenerationsCopied++
	m.stats.DeltasCopied += int64(len(generation.Deltas))
	for _, deltas := range generation.Exact {
		m.stats.DeltasCopied += int64(len(deltas))
	}
	return true, nil
}

func (m *Migrator) Verify() error {
	if err := VerifyEqual(m.source, m.target); err != nil {
		want, _ := m.source.Digest()
		got, _ := m.target.Digest()
		return fmt.Errorf("%w: source %s target %s", err, want, got)
	}
	return nil
}
