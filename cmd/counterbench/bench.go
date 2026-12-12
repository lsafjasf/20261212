package main

import (
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/lsafjasf/20261212/countermerge/internal/counterstore"
)

func runBenchmark(cfg Config, keep bool) (*Report, error) {
	started := time.Now()
	workDir := cfg.Dir
	cleanup := false
	if workDir == "" {
		tempDir, err := os.MkdirTemp("", "countermerge-bench-")
		if err != nil {
			return nil, err
		}
		workDir = tempDir
		cleanup = !keep
	}
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		return nil, err
	}
	cfg.Dir = workDir

	report := &Report{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Config:      cfg,
		Environment: Environment{
			GoOS:      runtimeGOOS(),
			GoArch:    runtimeGOARCH(),
			GoVersion: runtimeVersion(),
			CPUs:      runtimeCPUs(),
		},
		Checks: []Check{},
	}

	correctness, finalStore, _, err := runCorrectness(cfg, filepath.Join(workDir, "accept"))
	if err != nil {
		return report, fmt.Errorf("correctness phase: %w", err)
	}
	report.Correctness = correctness

	readKeys := buildReadKeys(cfg.Keys)
	latencySamples := runLatencySamples(cfg.Readers, cfg.ReadSamples, readKeys, finalStore.MergeGet)
	report.ReadLatency = latencyStatistics(latencySamples)
	if err := finalStore.Close(); err != nil {
		return report, fmt.Errorf("close final store: %w", err)
	}

	throughput, err := runThroughput(cfg, filepath.Join(workDir, "write-throughput"))
	if err != nil {
		return report, fmt.Errorf("throughput phase: %w", err)
	}
	report.WriteThroughput = throughput

	peakRSS := peakRSSMB()
	report.Memory = MemoryReport{
		PeakRSSMB: peakRSS,
		LimitMB:   cfg.MemoryLimitMB,
		Pass:      peakRSS <= float64(cfg.MemoryLimitMB),
	}
	report.Checks = buildChecks(cfg, correctness, report.ReadLatency, report.WriteThroughput, report.Memory)
	report.Pass = true
	for _, check := range report.Checks {
		if !check.Pass {
			report.Pass = false
			break
		}
	}
	report.DurationMS = time.Since(started).Milliseconds()

	if cleanup {
		_ = os.RemoveAll(workDir)
	}
	return report, nil
}

func runThroughput(cfg Config, root string) (ThroughputReport, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return ThroughputReport{}, err
	}
	baseline, err := counterstore.NewBaseline(filepath.Join(root, "baseline"))
	if err != nil {
		return ThroughputReport{}, err
	}
	defer baseline.Close()

	featureOptions := counterstore.DefaultOptions(filepath.Join(root, "feature"))
	featureOptions.SegmentMaxRecords = cfg.WriteUpdates*cfg.WriteRounds + 1
	featureOptions.CompactThreshold = 1 << 30
	featureOptions.MergeRead = true
	feature, err := counterstore.Open(featureOptions)
	if err != nil {
		return ThroughputReport{}, err
	}
	feature.EnableMergeRead()
	defer feature.Close()

	warmup := cfg.WriteUpdates / 100
	if warmup < 100 {
		warmup = 100
	}
	if warmup > cfg.WriteUpdates {
		warmup = cfg.WriteUpdates
	}
	if _, err := runWriteWorkers(2, warmup, cfg.Keys, baseline.Add, 99001); err != nil {
		return ThroughputReport{}, err
	}
	if _, err := runWriteWorkers(2, warmup, cfg.Keys, feature.Add, 99002); err != nil {
		return ThroughputReport{}, err
	}

	rounds := make([]ThroughputRound, 0, cfg.WriteRounds)
	baselineRates := make([]float64, 0, cfg.WriteRounds)
	featureRates := make([]float64, 0, cfg.WriteRounds)
	for round := 0; round < cfg.WriteRounds; round++ {
		baselineRate, err := runWriteWorkers(cfg.Writers, cfg.WriteUpdates, cfg.Keys, baseline.Add, int64(20000+round*101))
		if err != nil {
			return ThroughputReport{}, err
		}
		featureRate, err := runWriteWorkers(cfg.Writers, cfg.WriteUpdates, cfg.Keys, feature.Add, int64(30000+round*101))
		if err != nil {
			return ThroughputReport{}, err
		}
		ratio := featureRate / baselineRate
		rounds = append(rounds, ThroughputRound{
			BaselineOpsPerSec: baselineRate,
			FeatureOpsPerSec:  featureRate,
			Ratio:             ratio,
		})
		baselineRates = append(baselineRates, baselineRate)
		featureRates = append(featureRates, featureRate)
	}

	baselineMedian := medianFloat(baselineRates)
	featureMedian := medianFloat(featureRates)
	ratio := featureMedian / baselineMedian
	return ThroughputReport{
		Rounds:                  rounds,
		BaselineMedianOpsPerSec: baselineMedian,
		FeatureMedianOpsPerSec:  featureMedian,
		Ratio:                   ratio,
		MinimumRatio:            throughputFloor,
		Pass:                    ratio >= throughputFloor,
	}, nil
}
