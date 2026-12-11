package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"layerhandover/internal/bench"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 || args[0] != "bench" {
		fmt.Fprintln(os.Stderr, "usage: layerhandover bench [flags]")
		return 2
	}
	flags := flag.NewFlagSet("bench", flag.ContinueOnError)
	config := bench.Config{}
	flags.IntVar(&config.Layers, "layers", 100000, "number of unique layers")
	flags.IntVar(&config.LayerSize, "layer-size", 256, "bytes per generated layer")
	flags.IntVar(&config.Workers, "workers", 4, "migration worker count")
	flags.IntVar(&config.PullWorkers, "pull-workers", 8, "concurrent pull workers")
	flags.DurationVar(&config.Baseline, "baseline", 2*time.Second, "baseline pull measurement window")
	flags.DurationVar(&config.PostWindow, "post", time.Second, "post-cutover pull measurement window")
	flags.StringVar(&config.Root, "root", "", "parent directory for source and target repositories")
	flags.BoolVar(&config.Keep, "keep", false, "keep the generated repositories")
	jsonPath := flags.String("json", "", "write the full result to this path")
	if err := flags.Parse(args[1:]); err != nil {
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	result, err := bench.Run(ctx, config)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
		return 1
	}
	data, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "encode result: %v\n", err)
		return 1
	}
	fmt.Println(string(data))
	if *jsonPath != "" {
		if err := os.WriteFile(*jsonPath, append(data, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write result: %v\n", err)
			return 1
		}
	}
	printSummary(result)
	if !result.Pass {
		return 1
	}
	return 0
}

func printSummary(result bench.Result) {
	checks := result.Checks
	fmt.Fprintf(os.Stderr,
		"layers=%d copy=%.1fms verify=%.1fms cutover=%.3fms temp=%.4f%% pulls=%.1f%% pass=%t\n",
		result.Migration.UniqueLayers,
		result.Migration.CopyDurationMS,
		result.Migration.VerifyDurationMS,
		result.Migration.CutoverDurationMS,
		result.Migration.TempRatio*100,
		result.ThroughputRatio*100,
		checks.ManifestComplete && checks.DigestsVerified &&
			checks.ZeroMixedGenerations && checks.ZeroDigestMismatches &&
			checks.ZeroPullErrors && checks.CutoverWithin18s &&
			checks.MigrationWithin12m && checks.TempWithin12Percent &&
			checks.ThroughputAtLeast75 && checks.ActiveGenerationTwo,
	)
}
