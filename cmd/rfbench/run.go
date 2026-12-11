package main

import (
	"fmt"
	"sync"
	"time"

	"lsm-range-filter/internal/rangefilter"
)

func adjustmentTargets(config options) []float64 {
	base := config.TargetFPR
	raw := []float64{base * 1.25, base * 0.75, base * 1.10, base}
	targets := make([]float64, 0, len(raw))
	for _, target := range raw {
		if target < 1e-6 {
			target = 1e-6
		}
		if target > 0.5 {
			target = 0.5
		}
		targets = append(targets, target)
	}
	return targets
}

func runAdjustmentSequence(engine *rangefilter.Engine, config options) (rangefilter.AdjustReport, error) {
	var lastReport rangefilter.AdjustReport
	targets := adjustmentTargets(config)
	for index, target := range targets {
		report, err := engine.AdjustBudget(target)
		if err != nil {
			return lastReport, err
		}
		lastReport = report
		if index < len(targets)-1 {
			time.Sleep(2 * time.Millisecond)
		}
	}
	return lastReport, nil
}

func runBenchmark(config options) (*Report, error) {
	report := &Report{
		GeneratedAt: time.Now().UTC(),
		Options:     Options{},
	}

	engine, records, loadDuration, err := loadWorkload(config)
	if err != nil {
		return nil, fmt.Errorf("load workload: %w", err)
	}
	report.LoadMS = float64(loadDuration.Nanoseconds()) / 1e6
	report.Correctness = measureCorrectness(engine, config)

	var adjustmentWait sync.WaitGroup
	var lastAdjustment rangefilter.AdjustReport
	var adjustmentErr error
	if config.ConcurrentAdjust {
		adjustmentWait.Add(1)
		go func() {
			defer adjustmentWait.Done()
			lastAdjustment, adjustmentErr = runAdjustmentSequence(engine, config)
		}()
	}

	report.Latency = measureLatency(engine, config)

	if config.ConcurrentAdjust {
		adjustmentWait.Wait()
	} else {
		lastAdjustment, adjustmentErr = runAdjustmentSequence(engine, config)
	}
	if adjustmentErr != nil {
		return nil, fmt.Errorf("online budget adjustment: %w", adjustmentErr)
	}

	report.Scan = measureScan(records, engine, config)

	filterBytes := engine.FilterMemoryBytes()
	limitBytes := config.MemoryLimitMB << 20
	report.Memory = MemoryReport{
		FilterBytes: filterBytes,
		FilterMiB:   float64(filterBytes) / bytesPerMiB,
		LimitBytes:  limitBytes,
		LimitMiB:    config.MemoryLimitMB,
		Pass:        filterBytes <= limitBytes,
	}

	finalBudget := engine.Budget()
	theoreticalFPR := lastAdjustment.TheoreticalFPR
	memoryConstrained := false
	for _, plan := range lastAdjustment.Plans {
		if plan.MemoryConstrained {
			memoryConstrained = true
		}
	}
	report.Budget = BudgetReport{
		RequestedFPR:      config.TargetFPR,
		AppliedFPR:        finalBudget.TargetFPR,
		Generation:        finalBudget.Generation,
		Keys:              config.Keys,
		Segments:          len(engine.Segments()),
		TheoreticalFPR:    theoreticalFPR,
		MemoryConstrained: memoryConstrained,
		RebuildDurationMS: lastAdjustment.RebuildDurationMS,
	}

	failures := make([]string, 0)
	if report.Correctness.ExistingMisses != 0 || report.Latency.ExistingMisses != 0 {
		failures = append(failures, "existing-key misses are not zero")
	}
	if report.Correctness.AbsentUnexpected != 0 {
		failures = append(failures, "an absent key was returned as existing")
	}
	if !report.Correctness.FPRPass {
		failures = append(failures, fmt.Sprintf("observed FPR %.4f is not below %.2f", report.Correctness.ObservedFPR, fprLimit))
	}
	if !report.Latency.TailPass {
		failures = append(failures, fmt.Sprintf("point tail latency p999/max %.4f/%.4f ms exceeds %.0f ms",
			report.Latency.P999MS, report.Latency.MaxMS, tailLimitMS))
	}
	if !report.Memory.Pass {
		failures = append(failures, fmt.Sprintf("filter memory %d bytes exceeds %d bytes", filterBytes, limitBytes))
	}
	if !report.Scan.Pass {
		failures = append(failures, fmt.Sprintf("scan throughput ratio %.3f is below %.2f", report.Scan.ThroughputRatio, scanRatioFloor))
	}
	report.Failures = failures
	report.AllPass = len(failures) == 0
	return report, nil
}
