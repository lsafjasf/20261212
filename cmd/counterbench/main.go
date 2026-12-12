package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
)

func parseConfig(args []string) (Config, bool, bool, string, error) {
	cfg := Config{
		SetupUpdates:      240000,
		ConcurrentUpdates: 240000,
		HotUpdates:        20000,
		Keys:              8000,
		ReadSamples:       40000,
		Readers:           8,
		Writers:           8,
		WriteUpdates:      100000,
		WriteRounds:       3,
		SegmentMaxRecords: 8192,
		CompactThreshold:  8,
		MemoryLimitMB:     448,
	}
	var strict bool
	var keep bool
	var jsonPath string

	flags := flag.NewFlagSet("counterbench", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.StringVar(&cfg.Dir, "dir", "", "working directory (default: temporary directory)")
	flags.IntVar(&cfg.SetupUpdates, "setup-updates", cfg.SetupUpdates, "sequential updates used to create historical fragments")
	flags.IntVar(&cfg.ConcurrentUpdates, "concurrent-updates", cfg.ConcurrentUpdates, "random concurrent updates during the read/compaction phase")
	flags.IntVar(&cfg.HotUpdates, "hot-updates", cfg.HotUpdates, "dedicated monotonic hot-key updates used for zero/regression detection")
	flags.IntVar(&cfg.Keys, "keys", cfg.Keys, "number of random counter keys")
	flags.IntVar(&cfg.ReadSamples, "read-samples", cfg.ReadSamples, "total merged-read latency samples")
	flags.IntVar(&cfg.Readers, "readers", cfg.Readers, "concurrent merge-read workers")
	flags.IntVar(&cfg.Writers, "writers", cfg.Writers, "concurrent random-write workers")
	flags.IntVar(&cfg.WriteUpdates, "write-updates", cfg.WriteUpdates, "updates per write-throughput round")
	flags.IntVar(&cfg.WriteRounds, "write-rounds", cfg.WriteRounds, "matched baseline/feature write rounds")
	flags.IntVar(&cfg.SegmentMaxRecords, "segment-records", cfg.SegmentMaxRecords, "records before an active fragment rotates")
	flags.IntVar(&cfg.CompactThreshold, "compact-threshold", cfg.CompactThreshold, "sealed fragment count that triggers background compaction")
	flags.IntVar(&cfg.MemoryLimitMB, "memory-limit-mb", cfg.MemoryLimitMB, "memory limit used by the runtime and RSS gate")
	flags.BoolVar(&strict, "strict", false, "exit with non-zero status when any SLO check fails")
	flags.BoolVar(&keep, "keep", false, "keep the generated working directory when using the default temp dir")
	flags.StringVar(&jsonPath, "json", "", "write the JSON acceptance report to this path")

	if err := flags.Parse(args); err != nil {
		return cfg, strict, keep, jsonPath, err
	}
	if cfg.Readers <= 0 {
		cfg.Readers = 1
	}
	if cfg.Writers <= 0 {
		cfg.Writers = 1
	}
	if cfg.WriteRounds <= 0 {
		cfg.WriteRounds = 1
	}
	return cfg, strict, keep, jsonPath, nil
}

func main() {
	cfg, strict, keep, jsonPath, err := parseConfig(os.Args[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	report, err := runBenchmark(cfg, keep)
	if err != nil {
		fmt.Fprintf(os.Stderr, "counterbench failed: %v\n", err)
		os.Exit(1)
	}
	if jsonPath != "" {
		if err := writeReportJSON(jsonPath, *report); err != nil {
			fmt.Fprintf(os.Stderr, "write JSON report: %v\n", err)
			os.Exit(1)
		}
	}
	printReport(report, jsonPath)
	if strict && !report.Pass {
		os.Exit(1)
	}
}
