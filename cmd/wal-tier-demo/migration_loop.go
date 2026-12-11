package main

import (
	"context"
	"sync"
	"time"

	"github.com/lsafjasf/20261212/internal/wal"
)

type migrationCollector struct {
	mu    sync.Mutex
	stats migrationStats
}

func newMigrationCollector() *migrationCollector {
	return &migrationCollector{stats: migrationStats{reports: []wal.SegmentMigrationReport{}}}
}

func (c *migrationCollector) progress(report wal.SegmentMigrationReport) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stats.reports = append(c.stats.reports, report)
	c.stats.segments++
	c.stats.bytes += report.Bytes
	c.stats.copyDuration += report.CopyDuration
}

func (c *migrationCollector) snapshot() migrationStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.stats
	out.reports = append([]wal.SegmentMigrationReport(nil), c.stats.reports...)
	return out
}

func startMigrationLoop(ctx context.Context, target *wal.WAL, rateBps int64, collector *migrationCollector) (*sync.WaitGroup, <-chan error, *wal.RateLimiter) {
	limiter := wal.NewRateLimiter(rateBps)
	errCh := make(chan error, 1)
	var waitGroup sync.WaitGroup
	waitGroup.Add(1)
	go func() {
		defer waitGroup.Done()
		for {
			_, err := target.MigrateAll(ctx, wal.DefaultColdTier, wal.MigrationOptions{
				Limiter:  limiter,
				Progress: collector.progress,
			})
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				select {
				case errCh <- err:
				default:
				}
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	return &waitGroup, errCh, limiter
}
