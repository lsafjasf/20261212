package main

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"time"

	"github.com/lsafjasf/20261212/internal/wal"
)

func runScenario(opts scenarioOptions) (*scenarioReport, error) {
	report := &scenarioReport{
		Failures:            []string{},
		FinalTiers:          map[string]int{},
		SwitchBudget:        opts.switchTimeout,
		RecoveryBudget:      opts.recoveryTimeout,
		MigrationRateCapBps: opts.migrationRateBps,
	}

	dir := opts.dir
	if dir == "" {
		created, err := os.MkdirTemp("", "wal-tier-demo-")
		if err != nil {
			return nil, fmt.Errorf("create demo directory: %w", err)
		}
		dir = created
	} else if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create demo directory: %w", err)
	}
	report.Dir = dir

	segmentBytes := opts.segmentBytes
	if segmentBytes <= 0 {
		segmentBytes = 64 << 10
	}
	w, err := wal.OpenLocal(dir, segmentBytes, true)
	if err != nil {
		return nil, fmt.Errorf("open WAL: %w", err)
	}

	ctx, cancelMigration := context.WithCancel(context.Background())
	defer cancelMigration()
	collector := newMigrationCollector()
	migrationWG, migrationErrCh, migrationLimiter := startMigrationLoop(ctx, w, opts.migrationRateBps, collector)

	completed := &atomic.Int64{}
	switchReports := make(chan wal.SwitchReport, 1)
	switchErrors := make(chan error, 1)
	go func() {
		targetProgress := int64(plannedTotal(opts) / 4)
		if targetProgress < 1 {
			targetProgress = 1
		}
		deadline := time.Now().Add(10 * time.Second)
		for completed.Load() < targetProgress && time.Now().Before(deadline) {
			time.Sleep(opts.switchPoll)
		}
		switchReport, switchErr := w.SwitchWriteTier(wal.DefaultColdTier)
		if switchErr != nil {
			switchErrors <- switchErr
			return
		}
		switchReports <- switchReport
	}()

	workload := runWriters(opts, w, completed)
	report.RecordsRequested = opts.records
	report.RecordsWritten = workload.total
	report.Writers = opts.writers
	report.PayloadBytes = opts.payloadBytes
	report.SegmentBytes = segmentBytes
	report.WriteDuration = workload.writeDuration
	if workload.writeDuration > 0 {
		report.WriteRecordsPerSecond = float64(workload.total) / workload.writeDuration.Seconds()
	}
	for _, appendErr := range workload.appendErrors {
		report.Failures = append(report.Failures, appendErr.Error())
	}

	select {
	case switchReport := <-switchReports:
		report.Switch = switchReport
	case switchErr := <-switchErrors:
		report.Failures = append(report.Failures, "online switch: "+switchErr.Error())
	case <-time.After(12 * time.Second):
		report.Failures = append(report.Failures, "online switch did not complete within 12s")
	}

	cancelMigration()
	migrationWG.Wait()
	select {
	case migrationErr := <-migrationErrCh:
		report.Failures = append(report.Failures, "background migration: "+migrationErr.Error())
	default:
	}

	if err := w.Rotate(); err != nil {
		report.Failures = append(report.Failures, "final rotate: "+err.Error())
	}
	finalMigration, err := w.MigrateAll(context.Background(), wal.DefaultColdTier, wal.MigrationOptions{
		Limiter:  migrationLimiter,
		Progress: collector.progress,
	})
	if err != nil {
		report.Failures = append(report.Failures, "final migration: "+err.Error())
	}
	_ = finalMigration
	if err := w.Close(); err != nil {
		report.Failures = append(report.Failures, "close WAL: "+err.Error())
	}

	openStarted := time.Now()
	reopened, err := wal.OpenLocal(dir, segmentBytes, true)
	report.OpenDuration = time.Since(openStarted)
	if err != nil {
		return report, fmt.Errorf("reopen WAL after close: %w", err)
	}
	defer reopened.Close()

	recoveryStarted := time.Now()
	recovery, recoveryErr := reopened.Recover()
	report.RecoverDuration = time.Since(recoveryStarted)
	report.RecoveryTotal = report.OpenDuration + report.RecoverDuration
	if recoveryErr != nil {
		report.Failures = append(report.Failures, "recovery: "+recoveryErr.Error())
	}

	records, audit, readErr := reopened.ReadAll()
	if readErr != nil {
		report.Failures = append(report.Failures, "read audit: "+readErr.Error())
	}
	report.SegmentsCatalog = len(reopened.Catalog().Segments)
	report.SegmentsRead = audit.SegmentReads
	report.DuplicateSegmentReads = audit.DuplicateSegmentReads
	report.SequenceGaps = len(audit.SequenceGaps)
	report.ChecksumFailures = len(recovery.ChecksumFailures)
	report.PayloadMismatches = verifyPayloads(records, workload.expected)
	for _, info := range reopened.Catalog().Segments {
		report.FinalTiers[info.Tier]++
	}

	stats := collector.snapshot()
	report.MigrationSegments = stats.segments
	report.MigrationBytes = stats.bytes
	report.MigrationCopyDuration = stats.copyDuration
	if stats.copyDuration > 0 {
		report.MigrationThroughputBps = float64(stats.bytes) / stats.copyDuration.Seconds()
	}

	report.SwitchWithinBudget = report.Switch.Cutover > 0 && report.Switch.Cutover <= opts.switchTimeout
	if !report.SwitchWithinBudget {
		report.Failures = append(report.Failures, fmt.Sprintf("switch cutover %s outside budget %s",
			report.Switch.Cutover, opts.switchTimeout))
	}
	report.RecoveryWithinBudget = recoveryErr == nil && report.RecoveryTotal <= opts.recoveryTimeout
	if !report.RecoveryWithinBudget {
		report.Failures = append(report.Failures, fmt.Sprintf("recovery %s outside budget %s",
			report.RecoveryTotal, opts.recoveryTimeout))
	}
	if len(records) != workload.total {
		report.Failures = append(report.Failures, fmt.Sprintf("record count %d want %d", len(records), workload.total))
	}
	if report.DuplicateSegmentReads != 0 {
		report.Failures = append(report.Failures, "duplicate segment reads detected")
	}
	if report.SequenceGaps != 0 {
		report.Failures = append(report.Failures, "sequence gaps detected")
	}
	if report.PayloadMismatches != 0 {
		report.Failures = append(report.Failures, fmt.Sprintf("%d payload mismatches/missing", report.PayloadMismatches))
	}
	if report.ChecksumFailures != 0 {
		report.Failures = append(report.Failures, fmt.Sprintf("%d checksum failures", report.ChecksumFailures))
	}
	report.Pass = len(report.Failures) == 0
	return report, nil
}
