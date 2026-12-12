package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

func executeAcceptance(cfg acceptanceConfig) (acceptanceReport, error) {
	report := acceptanceReport{
		StartedAt: time.Now(),
		Config:    cfg,
	}
	for _, subdir := range []string{"tail", "catchup"} {
		if err := os.RemoveAll(filepath.Join(cfg.WorkDir, subdir)); err != nil {
			return report, err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), cfg.Timeout)
	defer cancel()
	tail, err := executeTailPhase(ctx, cfg)
	if err != nil {
		return report, fmt.Errorf("tail phase: %w", err)
	}
	catchup, err := executeCatchupPhase(ctx, cfg)
	if err != nil {
		return report, fmt.Errorf("catch-up phase: %w", err)
	}
	report.Tail = tail
	report.Catchup = catchup
	report.Checks = buildChecks(cfg, tail, catchup)
	report.Pass = true
	for _, item := range report.Checks {
		if !item.Pass {
			report.Pass = false
			break
		}
	}
	report.FinishedAt = time.Now()
	return report, nil
}

func buildChecks(cfg acceptanceConfig, tail tailReport, catchup catchupReport) []acceptanceCheck {
	lsnErrors := float64(tail.MissingLSNs + tail.OutOfOrderLSNs)
	checks := []acceptanceCheck{
		check("continuous-writer-complete-prefix", float64(tail.ObservedTransactions), float64(tail.WriterTransactions), "==",
			"transactions", "tail scanner observed every committed transaction while the writer kept appending"),
		check("half-transaction-visibility-zero", float64(tail.HalfTransactionsVisible), 0, "<=",
			"events", "fresh prefix snapshots only returned complete COMMIT-bearing transactions"),
		check("duplicate-lsn-zero", float64(tail.DuplicateLSNs), 0, "<=",
			"lsns", "all BEGIN/DATA/COMMIT LSNs were unique"),
		check("lsn-contiguity", lsnErrors, 0, "<=",
			"lsn-errors", fmt.Sprintf("expected %d contiguous LSN frames", tail.ExpectedLSNs)),
		check("tail-latency-p99-within-2s", tail.LagP99MS, float64(cfg.TailLimit/time.Millisecond), "<=",
			"ms", fmt.Sprintf("commit timestamp to scanner callback, polling interval %s", cfg.ScanInterval)),
		check("tail-latency-max-within-2s", tail.LagMaxMS, float64(cfg.TailLimit/time.Millisecond), "<=",
			"ms", "worst observed commit-to-read delay"),
		check("prefix-snapshots-healthy", float64(tail.SnapshotErrors), 0, "<=",
			"errors", fmt.Sprintf("ran %d concurrent ReadPrefix passes", tail.PrefixSnapshots)),
		check("cli-scan-entry", boolFloat(tail.CLIStateScanOK), 1, "==",
			"bool", "`tailreplica scan --summary` returned the final transaction count and LSN"),
		check("tail-replica-copy", boolFloat(tail.ReplicaCopiedPrefix), 1, "==",
			"bool", "replica.log is byte-identical to the committed primary prefix"),
		check("catchup-throughput-at-least-70pct-baseline", catchup.ThroughputRatio, cfg.ThroughputRatioMin, ">=",
			"ratio", "replica parse/group/copy/checkpoint throughput divided by baseline frame scan throughput"),
		check("catchup-applied-all-transactions", float64(catchup.AppliedTransactions), float64(cfg.CatchupTransactions), "==",
			"transactions", "cold replica child applied the full backlog"),
		check("catchup-duplicate-lsn-zero", float64(catchup.DuplicateLSNs), 0, "<=",
			"lsns", "cold catch-up skipped or duplicated no LSN"),
		check("replica-memory-under-384mb", catchup.RSSPeakMiB, bytesPerMiB(cfg.MemoryLimitBytes), "<=",
			"MiB", "/proc/self/status VmHWM of the replica CLI child"),
		check("replica-log-matches-source", boolFloat(catchup.LogMatchesSource), 1, "==",
			"bool", "cold copy and restart recovery preserve the exact committed byte prefix"),
		check("restart-resume-no-duplicate-application", float64(catchup.RestartApplied), 0, "<=",
			"events", "checkpoint resumes at the committed source offset"),
	}
	return checks
}

func boolFloat(value bool) float64 {
	if value {
		return 1
	}
	return 0
}

func printAcceptance(report acceptanceReport) {
	fmt.Printf("acceptance pass=%t workdir=%s\n", report.Pass, report.Config.WorkDir)
	fmt.Printf("tail: tx=%d observed=%d dup_lsn=%d half=%d p99_ms=%.3f max_ms=%.3f snapshots=%d\n",
		report.Tail.WriterTransactions, report.Tail.ObservedTransactions,
		report.Tail.DuplicateLSNs, report.Tail.HalfTransactionsVisible,
		report.Tail.LagP99MS, report.Tail.LagMaxMS, report.Tail.PrefixSnapshots)
	fmt.Printf("catchup: baseline=%.1f MiB/s replica=%.1f MiB/s ratio=%.3f rss_peak=%.1f MiB matches=%t restart_applied=%d\n",
		report.Catchup.BaselineThroughputMiB, report.Catchup.ReplicaThroughputMiB,
		report.Catchup.ThroughputRatio, report.Catchup.RSSPeakMiB,
		report.Catchup.LogMatchesSource, report.Catchup.RestartApplied)
	for _, item := range report.Checks {
		status := "PASS"
		if !item.Pass {
			status = "FAIL"
		}
		fmt.Printf("  [%s] %s actual=%.6g limit=%.6g %s %s\n",
			status, item.Name, item.Actual, item.Limit, item.Operator, item.Unit)
	}
}
