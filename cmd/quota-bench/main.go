package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"crossregionquota/internal/quota"
)

const memoryLimitBytes = int64(256 * 1024 * 1024)

type MemoryReport struct {
	LimitBytes      int64   `json:"limit_bytes"`
	PeakRSSBytes    int64   `json:"peak_rss_bytes"`
	PeakRSSMiB      float64 `json:"peak_rss_mib"`
	HeapAllocBytes  uint64  `json:"heap_alloc_bytes"`
	HeapInuseBytes  uint64  `json:"heap_inuse_bytes"`
	SysBytes        uint64  `json:"sys_bytes"`
	StackInuseBytes uint64  `json:"stack_inuse_bytes"`
	WithinLimit     bool    `json:"within_limit"`
}

type Report struct {
	UID              string                  `json:"uid"`
	GeneratedAt      time.Time               `json:"generated_at"`
	Checks           map[string]bool         `json:"checks"`
	WindowAudit      WindowAuditReport       `json:"window_audit"`
	Throughput       ThroughputReport        `json:"throughput"`
	SafetyProbe      SafetyReport            `json:"safety_probe"`
	Convergence      quota.ConvergenceReport `json:"convergence"`
	ConvergenceError string                  `json:"convergence_error,omitempty"`
	Memory           MemoryReport            `json:"memory"`
	AllChecksPassed  bool                    `json:"all_checks_passed"`
	FailureReasons   []string                `json:"failure_reasons,omitempty"`
}

func main() {
	switches := flag.Int("switches", 1_000_000, "logical window switches to audit")
	workers := flag.Int("workers", runtime.NumCPU(), "concurrent load workers")
	requestsPerWorker := flag.Int("requests-per-worker", 100_000, "Allow calls per worker in each throughput run")
	convergenceLoans := flag.Int("convergence-loans", 6, "borrow grants in convergence scenario")
	convergenceTraffic := flag.Int("convergence-traffic", 20_000, "admissions per borrower in convergence scenario")
	convergenceLatencyMS := flag.Int("convergence-latency-ms", 25, "simulated one-message cross-region latency")
	output := flag.String("output", "artifacts/quota-report.json", "JSON report path; use - for stdout")
	flag.Parse()

	if *switches <= 0 || *workers <= 0 || *requestsPerWorker <= 0 || *convergenceLoans <= 0 || *convergenceTraffic < 0 {
		fmt.Fprintln(os.Stderr, "all counts must be positive where applicable")
		os.Exit(2)
	}

	sampler := startMemorySampler(10 * time.Millisecond)

	windowReport, err := runWindowAudit(*switches)
	if err != nil {
		fmt.Fprintln(os.Stderr, "window audit failed:", err)
		os.Exit(1)
	}

	throughputReport, err := runThroughput(*workers, *requestsPerWorker)
	if err != nil {
		fmt.Fprintln(os.Stderr, "throughput benchmark failed:", err)
		os.Exit(1)
	}
	safetyReport, err := runSafetyProbe(*workers, 10_000)
	if err != nil {
		fmt.Fprintln(os.Stderr, "safety probe failed:", err)
		os.Exit(1)
	}

	cfg := quota.DefaultConfig()
	cfg.ReconcileInterval = 25 * time.Millisecond
	cfg.MessageLatency = time.Duration(*convergenceLatencyMS) * time.Millisecond
	cfg.ConvergenceDeadline = 12 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	convergenceReport, convergenceErr := quota.RunConvergence(
		ctx, cfg, *convergenceLoans, int64(*convergenceTraffic),
	)

	peakRSS := sampler.Stop()
	runtime.GC()
	runtime.GC()
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)
	memoryReport := MemoryReport{
		LimitBytes:      memoryLimitBytes,
		PeakRSSBytes:    peakRSS,
		PeakRSSMiB:      float64(peakRSS) / (1024 * 1024),
		HeapAllocBytes:  memStats.HeapAlloc,
		HeapInuseBytes:  memStats.HeapInuse,
		SysBytes:        memStats.Sys,
		StackInuseBytes: memStats.StackInuse,
		WithinLimit:     peakRSS > 0 && peakRSS <= memoryLimitBytes,
	}

	checks := map[string]bool{
		"million_window_switch_count_drift_zero":  windowReport.ZeroDrift,
		"borrow_hard_cap_and_no_oversell":         safetyReport.OK,
		"throughput_at_least_75_percent_baseline": throughputReport.ThroughputOK,
		"cross_region_convergence_within_12s":     convergenceErr == nil && convergenceReport.Converged && convergenceReport.Duration <= 12*time.Second,
		"zero_negative_balances_after_return":     safetyReport.NegativeBalancesAfterReturn == 0 && convergenceReport.NegativeBalances == 0,
		"memory_at_most_256_mib":                  memoryReport.WithinLimit,
	}

	report := Report{
		UID:         "4-0034",
		GeneratedAt: time.Now(),
		Checks:      checks,
		WindowAudit: windowReport,
		Throughput:  throughputReport,
		SafetyProbe: safetyReport,
		Convergence: convergenceReport,
		Memory:      memoryReport,
	}
	if convergenceErr != nil {
		report.ConvergenceError = convergenceErr.Error()
	}
	for name, ok := range checks {
		if !ok {
			report.FailureReasons = append(report.FailureReasons, name)
		}
	}
	report.AllChecksPassed = len(report.FailureReasons) == 0

	if *output == "-" {
		encoder := json.NewEncoder(os.Stdout)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(report); err != nil {
			fmt.Fprintln(os.Stderr, "encode report:", err)
			os.Exit(1)
		}
	} else {
		if err := os.MkdirAll(filepath.Dir(*output), 0o755); err != nil {
			fmt.Fprintln(os.Stderr, "create report directory:", err)
			os.Exit(1)
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintln(os.Stderr, "marshal report:", err)
			os.Exit(1)
		}
		if err := os.WriteFile(*output, append(data, '\n'), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "write report:", err)
			os.Exit(1)
		}
		printSummary(report, *output)
	}

	if !report.AllChecksPassed {
		os.Exit(1)
	}
}

func printSummary(report Report, output string) {
	fmt.Printf("report written: %s\n", output)
	fmt.Printf("window switches: %d, drift accepted=%d rejected=%d, duration=%s\n",
		report.WindowAudit.Switches, report.WindowAudit.AcceptedDrift, report.WindowAudit.RejectedDrift,
		report.WindowAudit.Duration)
	fmt.Printf("throughput: baseline %.0f ops/s, borrow %.0f ops/s, ratio %.3f (floor %.2f)\n",
		report.Throughput.BaselineOpsPerSec, report.Throughput.BorrowOpsPerSec,
		report.Throughput.ThroughputRatio, report.Throughput.ThroughputFloor)
	fmt.Printf("safety probe: requests=%d accepted=%d excess=%d negative_after_return=%d violations=%d\n",
		report.SafetyProbe.ProbeRequests, report.SafetyProbe.Accepted, report.SafetyProbe.ExcessAdmissions,
		report.SafetyProbe.NegativeBalancesAfterReturn, report.SafetyProbe.InvariantViolations)
	fmt.Printf("convergence: %s (%.1f ms), skew=%d negative=%d oversold=%d\n",
		report.Convergence.Duration, report.Convergence.DurationMS,
		report.Convergence.MaxAccountSkew, report.Convergence.NegativeBalances,
		report.Convergence.OversoldAdmissions)
	fmt.Printf("memory peak RSS: %.1f MiB / 256 MiB\n", report.Memory.PeakRSSMiB)
	if report.AllChecksPassed {
		fmt.Println("acceptance: PASS")
		return
	}
	fmt.Println("acceptance: FAIL")
	for _, reason := range report.FailureReasons {
		fmt.Printf("  - %s\n", reason)
	}
}
