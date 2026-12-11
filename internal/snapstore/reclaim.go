package snapstore

import (
	"context"
	"fmt"
	"sort"
	"time"
)

type ReclaimOptions struct {
	PlanID          string
	BatchSize       int
	BatchDelay      time.Duration
	ObserverTimeout time.Duration
	IncludeOrphans  bool
}

type PhaseEvent struct {
	Phase         string `json:"phase"`
	At            string `json:"at"`
	SnapshotCount int    `json:"snapshot_count,omitempty"`
	BlockCount    int    `json:"block_count,omitempty"`
}

type ReclaimStats struct {
	PlanID         string       `json:"plan_id"`
	ElapsedSeconds float64      `json:"elapsed_seconds"`
	CandidateCount int          `json:"candidate_count"`
	CandidateBytes int64        `json:"candidate_bytes"`
	DeletedCount   int          `json:"deleted_count"`
	ReclaimedBytes int64        `json:"reclaimed_bytes"`
	SkippedCount   int          `json:"skipped_count"`
	SkippedBytes   int64        `json:"skipped_bytes"`
	Batches        int          `json:"batches"`
	Rounds         int          `json:"rounds"`
	ReturnRatio    float64      `json:"return_ratio"`
	PhaseEvents    []PhaseEvent `json:"phase_events"`
}

type reclaimCandidate struct {
	path string
	size int64
}

type reclaimPlan struct {
	ids            []string
	candidateCount int
	candidateBytes int64
}

func newCleanupContext(timeout time.Duration) (context.Context, context.CancelFunc) {
	if timeout <= 0 {
		timeout = DefaultCleanupDeadline
	}
	return context.WithTimeout(context.Background(), timeout)
}

func (s *Store) ReclaimAll(ctx context.Context, options ReclaimOptions) (stats ReclaimStats, err error) {
	s.reclaimMu.Lock()
	defer s.reclaimMu.Unlock()
	if s.closed.Load() {
		return ReclaimStats{}, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.cfg.CleanupDeadline)
		defer cancel()
	}
	options = s.normalizeReclaimOptions(options)
	stats = ReclaimStats{PlanID: options.PlanID}
	started := time.Now()
	defer func() {
		stats.ElapsedSeconds = time.Since(started).Seconds()
		if stats.CandidateBytes > 0 {
			stats.ReturnRatio = float64(stats.ReclaimedBytes) / float64(stats.CandidateBytes)
		}
	}()

	plan, err := s.buildPlan()
	if err != nil {
		return stats, err
	}
	stats.CandidateCount = plan.candidateCount
	stats.CandidateBytes = plan.candidateBytes
	stats.PhaseEvents = append(stats.PhaseEvents, PhaseEvent{
		Phase: "planned", At: started.UTC().Format(time.RFC3339Nano),
		SnapshotCount: len(plan.ids), BlockCount: plan.candidateCount,
	})

	deferred := make(map[string]struct{})
	var sinceBatch int
	for _, id := range plan.ids {
		if err := ctx.Err(); err != nil {
			stats.PhaseEvents = append(stats.PhaseEvents, PhaseEvent{
				Phase: "deadline", At: time.Now().UTC().Format(time.RFC3339Nano),
			})
			return stats, fmt.Errorf("%w: %v", ErrCleanupIncomplete, err)
		}
		snap, ok := s.retiredSnapshot(id)
		if !ok {
			continue
		}
		if !s.waitForObservers(ctx, snap, options.ObserverTimeout) {
			deferred[id] = struct{}{}
			stats.SkippedCount += len(snap.blocks)
			stats.SkippedBytes += s.blockBytes(snap.blocks)
			continue
		}
		candidates, err := s.releaseSnapshot(id)
		sinceBatch += len(candidates)
		stats.DeletedCount += len(candidates)
		for _, candidate := range candidates {
			stats.ReclaimedBytes += candidate.size
			removeBlockFile(candidate.path)
		}
		if err != nil {
			return stats, err
		}
		if len(candidates) == 0 {
			continue
		}
		if sinceBatch >= options.BatchSize {
			stats.Batches++
			sinceBatch = 0
			if !sleepContext(ctx, options.BatchDelay) {
				return stats, fmt.Errorf("%w: %v", ErrCleanupIncomplete, ctx.Err())
			}
		}
	}
	if sinceBatch > 0 {
		stats.Batches++
	}
	if options.IncludeOrphans {
		orphans, _ := s.releaseOrphans()
		stats.DeletedCount += len(orphans)
		for _, candidate := range orphans {
			stats.ReclaimedBytes += candidate.size
			removeBlockFile(candidate.path)
		}
	}
	if len(deferred) == 0 && options.IncludeOrphans {
		s.gcNeeded.Store(false)
	}
	stats.Rounds++
	stats.PhaseEvents = append(stats.PhaseEvents, PhaseEvent{
		Phase: "released", At: time.Now().UTC().Format(time.RFC3339Nano),
		SnapshotCount: len(plan.ids) - len(deferred), BlockCount: stats.DeletedCount,
	})
	if len(deferred) > 0 {
		return stats, fmt.Errorf("%w: %d snapshots deferred", ErrObserverTimeout, len(deferred))
	}
	return stats, nil
}

func (s *Store) normalizeReclaimOptions(options ReclaimOptions) ReclaimOptions {
	if options.PlanID == "" {
		options.PlanID = "cumulative"
	}
	if options.BatchSize <= 0 {
		options.BatchSize = s.cfg.ReclaimBatchSize
	}
	if options.BatchDelay <= 0 {
		options.BatchDelay = s.cfg.ReclaimBatchDelay
	}
	if options.ObserverTimeout <= 0 {
		options.ObserverTimeout = s.cfg.ObserverTimeout
	}
	return options
}

func (s *Store) buildPlan() (reclaimPlan, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.retired))
	for id := range s.retired {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	protected := make(map[string]int)
	for _, blockID := range s.active {
		protected[blockID]++
	}
	for _, snap := range s.snapshots {
		for _, blockID := range snap.blocks {
			protected[blockID]++
		}
	}
	seen := make(map[string]struct{})
	plan := reclaimPlan{ids: ids}
	for _, id := range ids {
		snap := s.retired[id]
		if snap == nil {
			continue
		}
		for _, blockID := range snap.blocks {
			if protected[blockID] > 0 {
				continue
			}
			if _, ok := seen[blockID]; ok {
				continue
			}
			seen[blockID] = struct{}{}
			plan.candidateCount++
			if meta := s.blocks[blockID]; meta != nil {
				plan.candidateBytes += meta.size
			}
		}
	}
	return plan, nil
}

func (s *Store) retiredSnapshot(id string) (*Snapshot, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	snap, ok := s.retired[id]
	return snap, ok
}

func (s *Store) blockBytes(blockIDs []string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var total int64
	for _, id := range blockIDs {
		if meta := s.blocks[id]; meta != nil {
			total += meta.size
		}
	}
	return total
}

func (s *Store) waitForObservers(ctx context.Context, snap *Snapshot, timeout time.Duration) bool {
	if snap.pins.Load() == 0 {
		return true
	}
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for snap.pins.Load() > 0 {
		select {
		case <-ctx.Done():
			return false
		case <-deadline.C:
			return snap.pins.Load() == 0
		case <-ticker.C:
		}
	}
	return true
}

func sleepContext(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return true
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
