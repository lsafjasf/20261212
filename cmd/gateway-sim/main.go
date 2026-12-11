package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"longconn-gateway/internal/sim"
)

func main() {
	duration := flag.Duration("duration", 12*time.Second, "simulated workload duration")
	seed := flag.Uint64("seed", 0x9e3779b97f4a7c15, "deterministic RNG seed")
	output := flag.String("output", "artifacts/handshake-benchmark.json", "JSON report path")
	flag.Parse()

	cfg := sim.DefaultConfig()
	cfg.Duration = *duration
	cfg.Seed = *seed
	report := sim.Run(cfg)

	if err := writeReport(*output, report); err != nil {
		fmt.Fprintf(os.Stderr, "write report: %v\n", err)
		os.Exit(1)
	}
	printSummary(report, *output)
	if !report.Pass {
		os.Exit(1)
	}
}

func writeReport(path string, report sim.Report) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}

func printSummary(report sim.Report, output string) {
	m := report.Metrics
	fmt.Printf("healthy: %d/%d (%.5f%%), p50 %.2f ms, p99 %.2f ms\n",
		m.Healthy.Succeeded,
		m.Healthy.Offered,
		m.Healthy.SuccessRate*100,
		m.Healthy.P50MS,
		m.Healthy.P99MS,
	)
	fmt.Printf("low tier: %d admitted, %d timed out, max wait %.2f ms (limit %.0f ms)\n",
		m.LowTier.Admitted,
		m.LowTier.TimedOut,
		m.LowTier.MaxWaitMS,
		m.LowTier.WaitLimitMS,
	)
	fmt.Printf("handshake buffer: peak %.2f MB / %.0f MB\n", m.Buffer.PeakMB, m.Buffer.LimitMB)
	fmt.Printf("runtime quota: low %d..%d, premium %d..%d, standard %d..%d\n",
		m.Quotas.LowMin, m.Quotas.LowMax,
		m.Quotas.PremiumMin, m.Quotas.PremiumMax,
		m.Quotas.StandardMin, m.Quotas.StandardMax,
	)
	fmt.Printf("existing sessions: %d, closed by admission: %d\n",
		m.ExistingSessions.Remaining,
		m.ExistingSessions.ClosedByAdmission,
	)
	fmt.Printf("server push: %d/%d (%.5f%%), p99 %.2f ms\n",
		m.Push.Delivered,
		m.Push.Offered,
		m.Push.SuccessRate*100,
		m.Push.P99MS,
	)
	fmt.Printf("report: %s\n", output)
	if report.Pass {
		fmt.Println("PASS: all acceptance thresholds satisfied")
		return
	}
	fmt.Println("FAIL: acceptance threshold breached")
	for name, ok := range report.Checks {
		if !ok {
			fmt.Printf("  failed: %s\n", name)
		}
	}
}
