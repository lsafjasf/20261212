package wal

import (
	"context"
	"sync"
	"time"
)

// MigrationOptions controls one segment or one MigrateAll run.
type MigrationOptions struct {
	// RateBytesPerSecond creates a shared token bucket when Limiter is nil.
	RateBytesPerSecond int64
	// Limiter is shared across segments in a MigrateAll run.
	Limiter *RateLimiter
	// Progress receives per-segment completion updates.
	Progress func(SegmentMigrationReport)
}

// SegmentMigrationReport is the measured result of moving one segment.
type SegmentMigrationReport struct {
	SegmentID       uint64        `json:"segment_id"`
	Name            string        `json:"name"`
	FromTier        string        `json:"from_tier"`
	ToTier          string        `json:"to_tier"`
	Bytes           int64         `json:"bytes"`
	CopyDuration    time.Duration `json:"copy_duration"`
	VerifyDuration  time.Duration `json:"verify_duration"`
	RenameDuration  time.Duration `json:"rename_duration"`
	CatalogDuration time.Duration `json:"catalog_duration"`
	TotalDuration   time.Duration `json:"total_duration"`
	ThroughputBps   float64       `json:"throughput_bps"`
	CutoverDuration time.Duration `json:"cutover_duration"`
}

// MigrationSummary aggregates a planned migration run.
type MigrationSummary struct {
	Segments int                      `json:"segments"`
	Bytes    int64                    `json:"bytes"`
	Duration time.Duration            `json:"duration"`
	Reports  []SegmentMigrationReport `json:"reports"`
}

// PlanMigration returns sealed segments whose authoritative tier is not target.
// The active segment is excluded because its file may still receive writes.
func (w *WAL) PlanMigration(target string) []SegmentInfo {
	w.mu.RLock()
	defer w.mu.RUnlock()
	plan := make([]SegmentInfo, 0, len(w.manifest.Segments))
	for _, info := range w.manifest.Segments {
		if info.State == SegmentActive {
			continue
		}
		if info.Tier == target {
			continue
		}
		plan = append(plan, info)
	}
	return plan
}

// MigrateAll migrates every eligible sealed segment to target sequentially.
// A shared limiter keeps background copy throughput at the configured QoS.
func (w *WAL) MigrateAll(ctx context.Context, target string, opts MigrationOptions) (MigrationSummary, error) {
	if _, err := w.tier(target); err != nil {
		return MigrationSummary{}, err
	}
	plan := w.PlanMigration(target)
	if opts.Limiter == nil && opts.RateBytesPerSecond > 0 {
		opts.Limiter = NewRateLimiter(opts.RateBytesPerSecond)
	}
	summary := MigrationSummary{Reports: []SegmentMigrationReport{}}
	started := time.Now()
	for _, info := range plan {
		if err := ctx.Err(); err != nil {
			return summary, err
		}
		report, err := w.MigrateSegment(ctx, info.ID, target, opts)
		if err != nil {
			return summary, err
		}
		summary.Reports = append(summary.Reports, report)
		summary.Segments++
		summary.Bytes += report.Bytes
	}
	summary.Duration = time.Since(started)
	return summary, nil
}

// MigrationJob is a cancellable background MigrateAll run.
type MigrationJob struct {
	done    chan struct{}
	cancel  context.CancelFunc
	mu      sync.Mutex
	summary MigrationSummary
	err     error
}

// StartMigration launches a background migration. The caller can cancel ctx or
// call Job.Cancel.
func (w *WAL) StartMigration(ctx context.Context, target string, opts MigrationOptions) *MigrationJob {
	runCtx, cancel := context.WithCancel(ctx)
	job := &MigrationJob{done: make(chan struct{}), cancel: cancel}
	go func() {
		defer close(job.done)
		summary, err := w.MigrateAll(runCtx, target, opts)
		job.mu.Lock()
		job.summary = summary
		job.err = err
		job.mu.Unlock()
		cancel()
	}()
	return job
}

// Wait blocks until the background run finishes.
func (j *MigrationJob) Wait() (MigrationSummary, error) {
	<-j.done
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.summary, j.err
}

// Done returns a channel closed when the run finishes.
func (j *MigrationJob) Done() <-chan struct{} { return j.done }

// Cancel cancels the migration context.
func (j *MigrationJob) Cancel() { j.cancel() }
