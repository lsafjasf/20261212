package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"tailreplica"
)

func executeCatchupPhase(ctx context.Context, cfg acceptanceConfig) (catchupReport, error) {
	var report catchupReport
	catchupDir := filepath.Join(cfg.WorkDir, "catchup")
	primaryDir := filepath.Join(catchupDir, "primary")
	replicaDir := filepath.Join(catchupDir, "replica")
	if err := os.MkdirAll(primaryDir, 0o755); err != nil {
		return report, err
	}
	if err := os.MkdirAll(replicaDir, 0o755); err != nil {
		return report, err
	}
	walPath := filepath.Join(primaryDir, "wal.log")
	writerSummaryPath := filepath.Join(catchupDir, "writer-summary.json")
	if _, err := childCommand(ctx,
		"write",
		"--dir", primaryDir,
		"--txns", fmt.Sprint(cfg.CatchupTransactions),
		"--records", fmt.Sprint(cfg.CatchupRecords),
		"--payload-bytes", fmt.Sprint(cfg.CatchupPayloadBytes),
		"--summary", writerSummaryPath,
	); err != nil {
		return report, err
	}
	var writerSummary tailreplica.WriteSummary
	if err := readJSON(writerSummaryPath, &writerSummary); err != nil {
		return report, err
	}
	report.SourceBytes = writerSummary.TotalBytes
	if _, _, err := tailreplica.MeasurePrefixScan(walPath); err != nil {
		return report, err
	}

	type pair struct {
		baseline int64
		replica  tailreplica.ReplicaResult
		wall     int64
		dir      string
		ratio    float64
	}
	runs := make([]pair, 0, 3)
	for i := 0; i < 3; i++ {
		_, baselineNS, err := tailreplica.MeasurePrefixScan(walPath)
		if err != nil {
			return report, err
		}
		dir := replicaDir
		if i > 0 {
			dir = fmt.Sprintf("%s-%d", replicaDir, i+1)
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return report, err
			}
		}
		metricsPath := filepath.Join(catchupDir, fmt.Sprintf("replica-metrics-%d.json", i+1))
		replicaStart := time.Now()
		if _, err := childCommand(ctx,
			"replicate",
			"--source", walPath,
			"--replica-dir", dir,
			"--batch-bytes", fmt.Sprint(8<<20),
			"--summary", metricsPath,
		); err != nil {
			return report, err
		}
		wall := time.Since(replicaStart).Nanoseconds()
		var result tailreplica.ReplicaResult
		if err := readJSON(metricsPath, &result); err != nil {
			return report, err
		}
		ratio := 0.0
		if result.ElapsedNS > 0 {
			ratio = float64(baselineNS) / float64(result.ElapsedNS)
		}
		runs = append(runs, pair{baseline: baselineNS, replica: result, wall: wall, dir: dir, ratio: ratio})
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].baseline < runs[j].baseline })
	report.BaselineElapsedMS = float64(runs[1].baseline) / 1e6
	report.BaselineThroughputMiB = mibPerSecond(report.SourceBytes, runs[1].baseline)
	sort.Slice(runs, func(i, j int) bool { return runs[i].replica.ElapsedNS < runs[j].replica.ElapsedNS })
	chosen := runs[1]
	report.ReplicaElapsedMS = float64(chosen.replica.ElapsedNS) / 1e6
	report.ReplicaWallMS = float64(chosen.wall) / 1e6
	report.ReplicaThroughputMiB = mibPerSecond(report.SourceBytes, chosen.replica.ElapsedNS)
	report.ReplicaWallThroughputMiB = mibPerSecond(report.SourceBytes, chosen.wall)
	ratios := []float64{runs[0].ratio, runs[1].ratio, runs[2].ratio}
	sort.Float64s(ratios)
	report.ThroughputRatio = ratios[1]
	report.AppliedTransactions = chosen.replica.Metrics.AppliedTransactions
	report.DuplicateLSNs = chosen.replica.Metrics.DuplicateLSN
	report.RSSPeakMiB = bytesPerMiB(chosen.replica.Memory.PeakRSSBytes)
	report.RSSCurrentMiB = bytesPerMiB(chosen.replica.Memory.RSSBytes)
	matches, err := sameFileContent(walPath, filepath.Join(chosen.dir, "replica.log"))
	if err != nil {
		return report, err
	}
	report.LogMatchesSource = matches

	restartPath := filepath.Join(catchupDir, "restart-metrics.json")
	if _, err := childCommand(ctx,
		"replicate",
		"--source", walPath,
		"--replica-dir", chosen.dir,
		"--batch-bytes", fmt.Sprint(8<<20),
		"--summary", restartPath,
	); err != nil {
		return report, err
	}
	var restartResult tailreplica.ReplicaResult
	if err := readJSON(restartPath, &restartResult); err != nil {
		return report, err
	}
	report.RestartApplied = restartResult.Metrics.AppliedTransactions
	report.RestartDuplicateLSNs = restartResult.Metrics.DuplicateLSN
	return report, nil
}

func medianInt64(values []int64) int64 {
	if len(values) == 0 {
		return 0
	}
	copied := append([]int64(nil), values...)
	for i := 1; i < len(copied); i++ {
		for j := i; j > 0 && copied[j] < copied[j-1]; j-- {
			copied[j], copied[j-1] = copied[j-1], copied[j]
		}
	}
	return copied[len(copied)/2]
}
