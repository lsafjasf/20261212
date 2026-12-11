package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"
)

type config struct {
	dir             string
	keep            bool
	json            bool
	payloadBytes    int
	batchSize       int
	segmentMiB      int64
	baseline        time.Duration
	migrationWindow time.Duration
	recoveryMiB     uint64
	warmupBatches   int
	maxSwitch       time.Duration
	maxRecovery     time.Duration
	maxExtraMemory  uint64
	minThroughput   float64
}

type integrityReport struct {
	ExpectedRecords uint64 `json:"expected_records"`
	ReplayedRecords uint64 `json:"replayed_records"`
	Rollback        uint64 `json:"rollback"`
	Misreads        uint64 `json:"misreads"`
	BothLayouts     bool   `json:"both_layouts"`
	HashMatch       bool   `json:"hash_match"`
	SwitchRecords   uint64 `json:"switch_records"`
	Pass            bool   `json:"pass"`
}

type switchReport struct {
	From      string  `json:"from"`
	To        string  `json:"to"`
	ElapsedMS float64 `json:"elapsed_ms"`
	LimitMS   float64 `json:"limit_ms"`
	Pass      bool    `json:"pass"`
}

type throughputReport struct {
	BaselineMiBPerSec  float64 `json:"baseline_mib_per_sec"`
	MigrationMiBPerSec float64 `json:"migration_mib_per_sec"`
	Ratio              float64 `json:"ratio"`
	MinimumRatio       float64 `json:"minimum_ratio"`
	Pass               bool    `json:"pass"`
}

type recoveryReport struct {
	Bytes     uint64  `json:"bytes"`
	Records   uint64  `json:"records"`
	ElapsedMS float64 `json:"elapsed_ms"`
	LimitMS   float64 `json:"limit_ms"`
	MiBPerSec float64 `json:"mib_per_sec"`
	Pass      bool    `json:"pass"`
}

type memoryReport struct {
	BaselineMiB float64 `json:"baseline_mib"`
	PeakMiB     float64 `json:"peak_mib"`
	ExtraMiB    float64 `json:"extra_mib"`
	LimitMiB    float64 `json:"limit_mib"`
	Pass        bool    `json:"pass"`
}

type report struct {
	Pass       bool             `json:"pass"`
	Directory  string           `json:"directory"`
	Integrity  integrityReport  `json:"integrity"`
	Switch     switchReport     `json:"switch"`
	Throughput throughputReport `json:"throughput"`
	Recovery   recoveryReport   `json:"recovery"`
	Memory     memoryReport     `json:"memory"`
}

func main() {
	cfg := config{}
	flag.StringVar(&cfg.dir, "dir", "", "WAL directory; empty creates a temporary directory")
	flag.BoolVar(&cfg.keep, "keep", false, "keep the temporary WAL directory")
	flag.BoolVar(&cfg.json, "json", false, "emit one JSON report")
	flag.IntVar(&cfg.payloadBytes, "payload", 4096, "payload bytes per record (minimum 8)")
	flag.IntVar(&cfg.batchSize, "batch", 64, "records per fsync batch")
	flag.Int64Var(&cfg.segmentMiB, "segment-mb", 32, "segment size in MiB")
	flag.DurationVar(&cfg.baseline, "baseline", 2*time.Second, "baseline measurement duration")
	flag.DurationVar(&cfg.migrationWindow, "migration", 2*time.Second, "continuous-write window around the switch")
	flag.Uint64Var(&cfg.recoveryMiB, "recovery-mb", 256, "minimum committed payload size used for recovery timing")
	flag.IntVar(&cfg.warmupBatches, "warmup", 32, "warmup batches before baseline")
	flag.DurationVar(&cfg.maxSwitch, "max-switch", 6*time.Second, "layout switch latency limit")
	flag.DurationVar(&cfg.maxRecovery, "max-recovery", 14*time.Second, "first recovery latency limit")
	flag.Uint64Var(&cfg.maxExtraMemory, "max-extra-mb", 224, "additional RSS limit during switch")
	flag.Float64Var(&cfg.minThroughput, "min-throughput", 0.72, "migration/baseline throughput floor")
	flag.Parse()

	if cfg.payloadBytes < 8 {
		fmt.Fprintln(os.Stderr, "FAIL: -payload must be at least 8")
		os.Exit(2)
	}
	if cfg.batchSize <= 0 || cfg.segmentMiB <= 0 || cfg.baseline <= 0 || cfg.migrationWindow <= 0 {
		fmt.Fprintln(os.Stderr, "FAIL: batch, segment, baseline, and migration must be positive")
		os.Exit(2)
	}

	result, err := runBenchmark(cfg)
	if err != nil && result == nil {
		fmt.Fprintln(os.Stderr, "FAIL:", err)
		os.Exit(1)
	}
	printReport(result, cfg.json)
	if err != nil {
		fmt.Fprintln(os.Stderr, "FAIL:", err)
		os.Exit(1)
	}
}

func printReport(r *report, asJSON bool) {
	if asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(r)
		return
	}
	status := "PASS"
	if !r.Pass {
		status = "FAIL"
	}
	fmt.Printf("[%s] walbench directory=%s\n", status, r.Directory)
	fmt.Printf("  integrity : expected=%d replayed=%d rollback=%d misreads=%d layouts=%v hash=%v\n",
		r.Integrity.ExpectedRecords, r.Integrity.ReplayedRecords, r.Integrity.Rollback,
		r.Integrity.Misreads, r.Integrity.BothLayouts, r.Integrity.HashMatch)
	fmt.Printf("  switch    : %s -> %s %.3f ms (limit %.0f ms)\n",
		r.Switch.From, r.Switch.To, r.Switch.ElapsedMS, r.Switch.LimitMS)
	fmt.Printf("  throughput: baseline=%.1f MiB/s migration=%.1f MiB/s ratio=%.3f (floor %.3f)\n",
		r.Throughput.BaselineMiBPerSec, r.Throughput.MigrationMiBPerSec,
		r.Throughput.Ratio, r.Throughput.MinimumRatio)
	fmt.Printf("  recovery  : %d records, %.1f MiB in %.1f ms (%.1f MiB/s, limit %.0f ms)\n",
		r.Recovery.Records, float64(r.Recovery.Bytes)/(1<<20), r.Recovery.ElapsedMS,
		r.Recovery.MiBPerSec, r.Recovery.LimitMS)
	fmt.Printf("  memory    : baseline=%.1f MiB peak=%.1f MiB extra=%.1f MiB (limit %.0f MiB)\n",
		r.Memory.BaselineMiB, r.Memory.PeakMiB, r.Memory.ExtraMiB, r.Memory.LimitMiB)
}
