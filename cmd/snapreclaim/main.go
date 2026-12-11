package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"snapshotreclaim/internal/bench"
)

func main() {
	defaults := bench.DefaultOptions()
	var (
		workdir         = flag.String("workdir", "", "work directory (default: temporary directory)")
		snapshots       = flag.Int("snapshots", defaults.SnapshotCount, "number of snapshots to create and retire")
		blocksPer       = flag.Int("blocks-per-snapshot", defaults.BlocksPerSnapshot, "unique blocks owned by each snapshot")
		blockBytes      = flag.Int("block-bytes", defaults.BlockBytes, "payload bytes per block")
		activeKeys      = flag.Int("active-keys", defaults.ActiveKeyCount, "stable active key count")
		readers         = flag.Int("readers", defaults.ReaderCount, "concurrent point-read workers")
		baseline        = flag.Duration("baseline", time.Duration(defaults.BaselineSeconds*float64(time.Second)), "background baseline duration")
		batchSize       = flag.Int("batch-size", defaults.BatchSize, "blocks moved per reclaim batch")
		batchDelay      = flag.Duration("batch-delay", defaults.BatchDelay, "pause between reclaim batches")
		observerTimeout = flag.Duration("observer-timeout", defaults.ObserverTimeout, "maximum wait for snapshot observers")
		deadline        = flag.Duration("deadline", defaults.Deadline, "cleanup deadline")
		p95Limit        = flag.Float64("p95-limit-ms", defaults.P95LimitMS, "read p95 limit in milliseconds")
		reclaimLimit    = flag.Float64("reclaim-ratio", defaults.ReclaimRatioLimit, "minimum reclaimed byte ratio")
		backgroundLimit = flag.Float64("background-ratio", defaults.BackgroundRatioLimit, "minimum background ops ratio")
		syncWrites      = flag.Bool("sync", defaults.SyncWrites, "fsync catalog records")
		keep            = flag.Bool("keep", false, "keep the work directory")
		seed            = flag.Int64("seed", defaults.Seed, "deterministic workload seed")
		jsonPath        = flag.String("json", "", "write the JSON report to this path (use - for stdout)")
		quiet           = flag.Bool("quiet", false, "suppress the human-readable summary")
	)
	flag.Parse()

	options := defaults
	options.WorkDir = *workdir
	options.SnapshotCount = *snapshots
	options.BlocksPerSnapshot = *blocksPer
	options.BlockBytes = *blockBytes
	options.ActiveKeyCount = *activeKeys
	options.ReaderCount = *readers
	options.BaselineSeconds = baseline.Seconds()
	options.BatchSize = *batchSize
	options.BatchDelay = *batchDelay
	options.ObserverTimeout = *observerTimeout
	options.Deadline = *deadline
	options.P95LimitMS = *p95Limit
	options.ReclaimRatioLimit = *reclaimLimit
	options.BackgroundRatioLimit = *backgroundLimit
	options.SyncWrites = *syncWrites
	options.KeepWorkdir = *keep
	options.Seed = *seed

	report, err := bench.Run(options)
	if err != nil {
		fmt.Fprintln(os.Stderr, "snapreclaim:", err)
		os.Exit(2)
	}
	if *jsonPath != "" {
		payload, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintln(os.Stderr, "snapreclaim:", err)
			os.Exit(2)
		}
		payload = append(payload, '\n')
		if *jsonPath == "-" {
			if _, err := os.Stdout.Write(payload); err != nil {
				os.Exit(2)
			}
		} else {
			if err := os.MkdirAll(filepath.Dir(*jsonPath), 0o755); err != nil {
				fmt.Fprintln(os.Stderr, "snapreclaim:", err)
				os.Exit(2)
			}
			if err := os.WriteFile(*jsonPath, payload, 0o644); err != nil {
				fmt.Fprintln(os.Stderr, "snapreclaim:", err)
				os.Exit(2)
			}
		}
	}
	if !*quiet {
		fmt.Printf("result=%v snapshots=%d setup=%.3fs retire=%.3fs cleanup=%.3fs\n",
			report.OK, report.Metrics.SnapshotCount, report.Metrics.SetupElapsedSeconds,
			report.Metrics.ExitElapsedSeconds, report.Metrics.CleanupElapsedSeconds)
		fmt.Printf("reclaim_ratio=%.4f p95_ms=%.3f background_ops_ratio=%.4f active_blocks=%d\n",
			report.Metrics.Space.ReclaimRatio, report.Metrics.ReadLatency.P95MS,
			report.Metrics.BackgroundOpsRatio, report.Metrics.StoreStatsBeforeClose.BlockFiles)
		for name, check := range report.Checks {
			if !check.Passed {
				fmt.Printf("FAIL %s: %+v\n", name, check.Detail)
			}
		}
	}
	if !report.OK {
		os.Exit(1)
	}
}
