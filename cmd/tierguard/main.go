package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"tierguard/internal/bench"
	"tierguard/internal/catalog"
	"tierguard/internal/guard"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var err error
	switch os.Args[1] {
	case "bench":
		err = runBench(ctx, os.Args[2:])
	case "index":
		err = runIndex(os.Args[2:])
	case "verify":
		err = runVerify(ctx, os.Args[2:])
	default:
		usage()
		os.Exit(2)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "tierguard:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, `usage:
  tierguard bench [flags]    run hot/cold verification benchmark
  tierguard index FILE       create or replace FILE.tvg block digests
  tierguard verify FILE...   verify all blocks and exit non-zero on corruption`)
}

func runBench(ctx context.Context, args []string) error {
	defaults := bench.DefaultOptions()
	flags := flag.NewFlagSet("bench", flag.ContinueOnError)
	dir := flags.String("dir", "", "work directory (default: temporary directory)")
	hotFiles := flags.Int("hot-files", defaults.HotFiles, "number of hot files")
	hotMiB := flags.Int64("hot-mib", defaults.HotMiB, "size of each hot file")
	coldFiles := flags.Int("cold-files", defaults.ColdFiles, "number of cold files")
	coldMiB := flags.Int64("cold-mib", defaults.ColdMiB, "size of each cold file")
	blockSize := flags.Int("block-size", defaults.BlockSize, "verification block size")
	memoryMiB := flags.Int64("memory-mib", defaults.MemoryMiB, "extra-memory limit")
	cacheMiB := flags.Int64("cache-mib", defaults.CacheMiB, "block-cache budget")
	budgetMiB := flags.Int64("budget-mib", defaults.BudgetMiB, "shared background I/O bytes/s in MiB")
	burstMiB := flags.Int64("burst-mib", defaults.BurstMiB, "shared background I/O burst in MiB")
	workers := flags.Int("workers", defaults.Workers, "background scrub workers")
	coverage := flags.Float64("coverage", defaults.Coverage, "cold background verification coverage")
	samples := flags.Int("read-samples", defaults.ReadSamples, "hot read latency samples")
	jsonPath := flags.String("json", "", "write JSON report to this path")
	if err := flags.Parse(args); err != nil {
		return err
	}
	report, err := bench.Run(ctx, bench.Options{
		WorkDir:     *dir,
		HotFiles:    *hotFiles,
		HotMiB:      *hotMiB,
		ColdFiles:   *coldFiles,
		ColdMiB:     *coldMiB,
		BlockSize:   *blockSize,
		MemoryMiB:   *memoryMiB,
		CacheMiB:    *cacheMiB,
		BudgetMiB:   *budgetMiB,
		BurstMiB:    *burstMiB,
		Workers:     *workers,
		Coverage:    *coverage,
		ReadSamples: *samples,
	})
	if err != nil {
		return err
	}
	printReport(report)
	if *jsonPath != "" {
		if err := writeJSON(*jsonPath, report); err != nil {
			return err
		}
	}
	if !report.Passed {
		return fmt.Errorf("benchmark acceptance failed")
	}
	return nil
}

func printReport(report bench.Report) {
	fmt.Printf("corruption: detected=%d missed=%d leaked=%d\n",
		report.Corruption.Detected, report.Corruption.Missed, report.Corruption.Leaked)
	fmt.Printf("hot read: p50=%.3f ms p95=%.3f ms p99=%.3f ms\n",
		report.HotRead.P50MS, report.HotRead.P95MS, report.HotRead.P99MS)
	fmt.Printf("hot file verify: p50=%.3f ms p95=%.3f ms p99=%.3f ms\n",
		report.HotVerify.P50MS, report.HotVerify.P95MS, report.HotVerify.P99MS)
	fmt.Printf("cold throughput: baseline=%d B/s budgeted=%d B/s ratio=%.4f\n",
		report.Cold.BaselineBytesPerSecond, report.Cold.BudgetedBytesPerSecond, report.Cold.Ratio)
	fmt.Printf("coverage: sampled=%d baseline=%d reduction=%.4f\n",
		report.Coverage.SampledBytes, report.Coverage.BaselineBytes,
		report.Coverage.TrafficReduction)
	fmt.Printf("memory: extra=%.2f MiB cache=%.2f MiB metadata=%.2f MiB limit=%.2f MiB\n",
		float64(report.Memory.ExtraHeapBytes)/float64(1<<20),
		float64(report.Memory.CacheResident)/float64(1<<20),
		float64(report.Memory.MetadataBytes)/float64(1<<20),
		float64(report.Memory.MemoryLimit)/float64(1<<20))
	for _, check := range report.Checks {
		status := "PASS"
		if !check.Passed {
			status = "FAIL"
		}
		fmt.Printf("%s  %-22s %s\n", status, check.Name, check.Detail)
	}
	fmt.Printf("overall: %v\n", report.Passed)
}

func writeJSON(path string, value any) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(value); err != nil {
		file.Close()
		return err
	}
	return file.Close()
}

func runIndex(args []string) error {
	flags := flag.NewFlagSet("index", flag.ContinueOnError)
	blockSize := flags.Int("block-size", guard.DefaultBlockSize, "verification block size")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 1 {
		return fmt.Errorf("index requires exactly one data file")
	}
	index, err := catalog.Create(flags.Arg(0), *blockSize)
	if err != nil {
		return err
	}
	fmt.Printf("indexed %s: %d blocks, %d catalog bytes\n",
		index.DataPath, index.BlockCount(), index.ManifestSize)
	return nil
}

func runVerify(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("verify", flag.ContinueOnError)
	blockSize := flags.Int("block-size", guard.DefaultBlockSize, "guard block size")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() == 0 {
		return fmt.Errorf("verify requires at least one data file")
	}
	cfg := guard.DefaultConfig()
	cfg.BlockSize = *blockSize
	store, err := guard.New(cfg)
	if err != nil {
		return err
	}
	defer store.Close()
	if err := store.SetCoverage(guard.Cold, 1); err != nil {
		return err
	}
	files := make([]*guard.File, 0, flags.NArg())
	for _, path := range flags.Args() {
		file, err := store.Register(path, guard.Cold)
		if err != nil {
			return err
		}
		files = append(files, file)
	}
	result, err := store.Scrub(ctx, files, guard.Cold, 1)
	if err != nil {
		return err
	}
	for _, corruption := range result.Corruptions {
		fmt.Fprintln(os.Stderr, corruption.Error())
	}
	fmt.Printf("verified %d blocks (%d bytes) in %.3f ms; corruptions=%d\n",
		result.VerifiedBlocks, result.VerifiedBytes,
		float64(result.DurationNanos)/1e6, len(result.Corruptions))
	if len(result.Corruptions) != 0 {
		return fmt.Errorf("%d corrupt blocks", len(result.Corruptions))
	}
	return nil
}
