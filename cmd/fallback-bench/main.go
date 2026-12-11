package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"fallbackread/internal/harness"
)

func main() {
	volumeSize := flag.Int64("volume-size", 128<<20, "logical volume size in bytes")
	output := flag.String("out", "", "optional path to write the JSON report")
	flag.Parse()

	result, err := harness.Run(harness.Options{VolumeSize: *volumeSize})
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
		os.Exit(1)
	}

	encoded, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "encode report: %v\n", err)
		os.Exit(1)
	}
	fmt.Println(string(encoded))
	if *output != "" {
		if err := os.WriteFile(*output, append(encoded, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write report: %v\n", err)
			os.Exit(1)
		}
	}
	if !result.Pass {
		os.Exit(2)
	}
}
