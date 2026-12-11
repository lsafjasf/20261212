package main

import (
	"fmt"
	"time"
)

const (
	fprLimit       = 0.03
	tailLimitMS    = 70.0
	scanRatioFloor = 0.80
	bytesPerMiB    = 1 << 20
)

type Options struct{}

type BudgetReport struct {
	RequestedFPR      float64 `json:"requested_fpr"`
	AppliedFPR        float64 `json:"applied_fpr"`
	Generation        uint64  `json:"generation"`
	Keys              int     `json:"keys"`
	Segments          int     `json:"segments"`
	TheoreticalFPR    float64 `json:"theoretical_fpr"`
	MemoryConstrained bool    `json:"memory_constrained"`
	RebuildDurationMS float64 `json:"rebuild_duration_ms"`
}

type CorrectnessReport struct {
	ExistingChecked  int     `json:"existing_checked"`
	ExistingMisses   int     `json:"existing_misses"`
	AbsentProbes     int     `json:"absent_probes"`
	AbsentUnexpected int     `json:"absent_unexpected"`
	ObservedFPR      float64 `json:"observed_fpr"`
	FilterNegative   int     `json:"filter_negative"`
	ExactMiss        int     `json:"exact_miss"`
	RangeRejected    int     `json:"range_rejected"`
	ZeroMissPass     bool    `json:"zero_miss_pass"`
	FPRPass          bool    `json:"fpr_pass"`
}

type LatencyReport struct {
	Samples        int     `json:"samples"`
	P50MS          float64 `json:"p50_ms"`
	P99MS          float64 `json:"p99_ms"`
	P999MS         float64 `json:"p999_ms"`
	MaxMS          float64 `json:"max_ms"`
	ExistingMisses int     `json:"existing_misses"`
	TailPass       bool    `json:"tail_pass"`
}

type ScanReport struct {
	Keys               int     `json:"keys"`
	Rounds             int     `json:"rounds"`
	BaselineDurationMS float64 `json:"baseline_duration_ms"`
	FilteredDurationMS float64 `json:"filtered_duration_ms"`
	BaselineKeysPerSec float64 `json:"baseline_keys_per_sec"`
	FilteredKeysPerSec float64 `json:"filtered_keys_per_sec"`
	ThroughputRatio    float64 `json:"throughput_ratio"`
	Pass               bool    `json:"pass"`
	Checksum           uint64  `json:"-"`
}

type MemoryReport struct {
	FilterBytes int     `json:"filter_bytes"`
	FilterMiB   float64 `json:"filter_mib"`
	LimitBytes  int     `json:"limit_bytes"`
	LimitMiB    int     `json:"limit_mib"`
	Pass        bool    `json:"pass"`
}

type Report struct {
	GeneratedAt time.Time         `json:"generated_at"`
	Options     Options           `json:"options"`
	LoadMS      float64           `json:"load_ms"`
	Budget      BudgetReport      `json:"budget"`
	Correctness CorrectnessReport `json:"correctness"`
	Latency     LatencyReport     `json:"latency"`
	Scan        ScanReport        `json:"scan"`
	Memory      MemoryReport      `json:"memory"`
	AllPass     bool              `json:"all_pass"`
	Failures    []string          `json:"failures"`
}

func printSummary(config options, report *Report) {
	fmt.Println("LSM adaptive range-filter benchmark")
	fmt.Printf("keys=%d segments=%d target=%.3f seed=%d concurrent-adjust=%t\n",
		report.Budget.Keys, report.Budget.Segments, report.Budget.RequestedFPR, config.Seed, config.ConcurrentAdjust)
	fmt.Printf("load=%.1f ms initial-rebuild=%.1f ms applied-budget=%.4f theoretical-FPR=%.4f\n",
		report.LoadMS, report.Budget.RebuildDurationMS, report.Budget.AppliedFPR, report.Budget.TheoreticalFPR)
	fmt.Printf("correctness existing=%d misses=%d; absent=%d unexpected=%d observed-FPR=%.2f%%\n",
		report.Correctness.ExistingChecked, report.Correctness.ExistingMisses,
		report.Correctness.AbsentProbes, report.Correctness.AbsentUnexpected,
		report.Correctness.ObservedFPR*100)
	fmt.Printf("point latency ms p50=%.4f p99=%.4f p999=%.4f max=%.4f (limit %.0f)\n",
		report.Latency.P50MS, report.Latency.P99MS, report.Latency.P999MS, report.Latency.MaxMS, tailLimitMS)
	fmt.Printf("scan keys/s baseline=%.0f filtered=%.0f ratio=%.3f (limit %.2f)\n",
		report.Scan.BaselineKeysPerSec, report.Scan.FilteredKeysPerSec,
		report.Scan.ThroughputRatio, scanRatioFloor)
	fmt.Printf("filter memory=%.2f MiB / %d MiB\n", report.Memory.FilterMiB, report.Memory.LimitMiB)
	if report.AllPass {
		fmt.Println("ACCEPTED: zero existing misses, FPR<3%, p999<70ms, memory<=192MiB, scan ratio>=0.80")
		return
	}
	fmt.Println("REJECTED:")
	for _, failure := range report.Failures {
		fmt.Printf("- %s\n", failure)
	}
}
