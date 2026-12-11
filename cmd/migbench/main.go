package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"time"
)

// Config holds the tunable scales for the two benchmark scenarios.
type Config struct {
	Subscriptions int
	Topics        int
	ChunkRows     int
	Workers       int
	BatchRows     int
	ChaosOps      int
	ChaosEvents   int
	MemoryLimitMB int
	JSON          string
	Strict        bool
}

// Gate is one machine-decidable SLO check.
type Gate struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
	Value  int64  `json:"value"`
	Limit  int64  `json:"limit"`
}

// Report is the full acceptance artifact.
type Report struct {
	GeneratedAt string      `json:"generated_at"`
	GoVersion   string      `json:"go_version"`
	Passed      bool        `json:"passed"`
	Gates       []Gate      `json:"gates"`
	Memory      MemoryBlock `json:"memory"`
	Scale       ScaleBlock  `json:"scale"`
	Chaos       ChaosBlock  `json:"chaos"`
}

func parseConfig(args []string) (Config, error) {
	cfg := Config{}
	fs := flag.NewFlagSet("migbench", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.IntVar(&cfg.Subscriptions, "subscriptions", 1_000_000, "baseline subscription rows")
	fs.IntVar(&cfg.Topics, "topics", 1000, "topic space size")
	fs.IntVar(&cfg.ChunkRows, "chunk-rows", 4096, "snapshot/reconcile chunk size")
	fs.IntVar(&cfg.Workers, "workers", 8, "parallel copy lanes")
	fs.IntVar(&cfg.BatchRows, "batch-rows", 1000, "drain batch size")
	fs.IntVar(&cfg.ChaosOps, "chaos-ops", 12000, "logical ops in the chaos scenario")
	fs.IntVar(&cfg.ChaosEvents, "chaos-events", 1000, "delivery events in the chaos scenario")
	fs.IntVar(&cfg.MemoryLimitMB, "memory-limit-mb", 512, "RSS gate in MiB")
	fs.StringVar(&cfg.JSON, "json", "artifacts/demo-result.json", "report output path")
	fs.BoolVar(&cfg.Strict, "strict", true, "exit non-zero when any gate fails")
	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func main() {
	cfg, err := parseConfig(os.Args[1:])
	if err != nil {
		os.Exit(2)
	}

	// Keep the Go heap comfortably below the 512 MiB process budget; the
	// previous 807 MiB peak came from unbounded growth during the bulk copy.
	debug.SetMemoryLimit(int64(cfg.MemoryLimitMB-96) * 1024 * 1024)
	debug.SetGCPercent(50)

	sampler := startMemorySampler(50 * time.Millisecond)

	scale := runScale(cfg)
	runtime.GC()
	chaos := runChaos(cfg)

	mem := sampler.Stop()
	mem.LimitMB = cfg.MemoryLimitMB

	report := buildReport(cfg, mem, scale, chaos)
	writeReport(cfg.JSON, report)

	for _, g := range report.Gates {
		status := "PASS"
		if !g.Passed {
			status = "FAIL"
		}
		fmt.Printf("%-32s %s %s\n", g.Name, status, g.Detail)
	}
	fmt.Printf("memory: VmHWM=%.1f MiB sampledPeak=%.1f MiB heap=%.1f MiB limit=%d MiB\n",
		mem.VmHWMMB, mem.SampledPeakRSSMB, mem.HeapAllocMB, mem.LimitMB)

	if cfg.Strict && !report.Passed {
		os.Exit(1)
	}
}

func writeReport(path string, report *Report) {
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		panic(err)
	}
	data = append(data, '\n')
	if dir := path[:lastSlash(path)]; dir != "" {
		_ = os.MkdirAll(dir, 0o755)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "write report: %v\n", err)
	}
}

func lastSlash(s string) int {
	for i := len(s) - 1; i >= 0; i-- {
		if s[i] == '/' {
			return i
		}
	}
	return 0
}
