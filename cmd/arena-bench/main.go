package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"allocpools/internal/harness"
	"allocpools/internal/pool"
)

func main() {
	opts := harness.DefaultOptions()
	flag.IntVar(&opts.Jobs, "jobs", opts.Jobs, "number of concurrent allocation jobs")
	flag.DurationVar(&opts.Hold, "hold", opts.Hold, "time each object stays live")
	flag.DurationVar(&opts.Wait, "wait", opts.Wait, "maximum admission wait")
	flag.DurationVar(&opts.ReconfigureEvery, "reconfigure", opts.ReconfigureEvery, "gear-shift interval")
	flag.Parse()

	if opts.Wait > pool.DefaultWait {
		opts.Wait = pool.DefaultWait
	}
	result := harness.Run(opts)
	encoded, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	fmt.Println(string(encoded))
	fmt.Fprintln(os.Stderr, result.Summary())
	if !result.Pass {
		os.Exit(1)
	}
}
