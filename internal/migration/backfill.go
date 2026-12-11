package migration

import (
	"context"
	"time"

	"vectoridx/internal/vector"
)

func (m *Migrator) backfill(ctx context.Context, points []vector.Point) error {
	for start := 0; start < len(points); start += m.config.BatchSize {
		end := start + m.config.BatchSize
		if end > len(points) {
			end = len(points)
		}
		batch := points[start:end]
		if err := m.limiter.wait(ctx, wireBytes(batch)); err != nil {
			return err
		}
		if err := m.destination.UpsertBatch(ctx, batch); err != nil {
			return err
		}
	}
	return nil
}

func (m *Migrator) catchUp(ctx context.Context) error {
	for {
		if m.walLag() <= uint64(m.config.MaxCatchupLag) {
			return nil
		}
		if err := m.replayAvailable(ctx); err != nil {
			return err
		}
		timer := time.NewTimer(m.config.CatchupPollInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

// replayAvailable applies a prefix of the WAL. Writers may append while it is
// running; the applied sequence is advanced only after a mutation is durable
// in the destination index.
func (m *Migrator) replayAvailable(ctx context.Context) error {
	m.walMu.Lock()
	pending := make([]mutation, 0, len(m.wal))
	for _, entry := range m.wal {
		if entry.seq > m.appliedSeq {
			pending = append(pending, entry)
		}
	}
	m.walMu.Unlock()

	for _, entry := range pending {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := m.applyToDestination(ctx, entry.upserts, entry.deletes); err != nil {
			return err
		}
		m.walMu.Lock()
		if entry.seq > m.appliedSeq {
			m.appliedSeq = entry.seq
		}
		m.walMu.Unlock()
	}
	return nil
}

func (m *Migrator) walLag() uint64 {
	m.walMu.Lock()
	defer m.walMu.Unlock()
	if m.nextSeq <= m.appliedSeq {
		return 0
	}
	return m.nextSeq - m.appliedSeq
}

func (m *Migrator) clearWAL() {
	m.walMu.Lock()
	defer m.walMu.Unlock()
	m.wal = nil
}

func wireBytes(points []vector.Point) int64 {
	var total int64
	for _, point := range points {
		total += int64(len(point.ID) + len(point.Vector)*4 + 24)
	}
	return total
}
