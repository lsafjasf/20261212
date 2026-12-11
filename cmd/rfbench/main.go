package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
)

type options struct {
	Keys             int
	Segments         int
	TargetFPR        float64
	Seed             int64
	AbsentProbes     int
	LatencySamples   int
	ScanRounds       int
	ValueBytes       int
	MemoryLimitMB    int
	ConcurrentAdjust bool
	JSONOut          string
}

func parseOptions(args []string) (options, error) {
	var config options
	flags := flag.NewFlagSet("rfbench", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.IntVar(&config.Keys, "keys", 1_000_000, "number of unique existing keys")
	flags.IntVar(&config.Segments, "segments", 16, "number of immutable range segments")
	flags.Float64Var(&config.TargetFPR, "target", 0.02, "requested false-positive budget")
	flags.Int64Var(&config.Seed, "seed", 82745, "deterministic workload seed")
	flags.IntVar(&config.AbsentProbes, "absent", 200_000, "absent-key FPR probes")
	flags.IntVar(&config.LatencySamples, "latency", 100_000, "timed point-query samples")
	flags.IntVar(&config.ScanRounds, "scan-rounds", 20, "full sequential scan repetitions")
	flags.IntVar(&config.ValueBytes, "value-bytes", 32, "value payload size per key")
	flags.IntVar(&config.MemoryLimitMB, "memory-limit-mb", 192, "filter memory cap in MiB")
	flags.BoolVar(&config.ConcurrentAdjust, "concurrent-adjust", true, "rebuild budget while measuring latency")
	flags.StringVar(&config.JSONOut, "json-out", "", "write JSON report to this path")

	if err := flags.Parse(args); err != nil {
		return config, err
	}
	if config.Keys <= 0 || config.Segments <= 0 || config.AbsentProbes < 0 ||
		config.LatencySamples <= 0 || config.ScanRounds <= 0 || config.ValueBytes < 0 ||
		config.MemoryLimitMB <= 0 || config.TargetFPR <= 0 || config.TargetFPR >= 1 {
		return config, fmt.Errorf("invalid benchmark options")
	}
	return config, nil
}

func writeJSON(path string, report *Report) error {
	if directory := filepath.Dir(path); directory != "." && directory != "" {
		if err := os.MkdirAll(directory, 0o755); err != nil {
			return err
		}
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}

func main() {
	config, err := parseOptions(os.Args[1:])
	if err != nil {
		if err == flag.ErrHelp {
			os.Exit(0)
		}
		fmt.Fprintf(os.Stderr, "rfbench: %v\n", err)
		os.Exit(2)
	}

	report, err := runBenchmark(config)
	if err != nil {
		fmt.Fprintf(os.Stderr, "rfbench failed: %v\n", err)
		os.Exit(1)
	}
	if config.JSONOut != "" {
		if err := writeJSON(config.JSONOut, report); err != nil {
			fmt.Fprintf(os.Stderr, "write report: %v\n", err)
			os.Exit(1)
		}
	}
	printSummary(config, report)
	if !report.AllPass {
		os.Exit(1)
	}
}
