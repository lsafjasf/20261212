package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
)

func main() {
	options := Options{}
	flags := flag.NewFlagSet("walcheck", flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.IntVar(&options.Transactions, "transactions", 32768, "number of transactions in the acceptance log")
	flags.IntVar(&options.PayloadSize, "payload", 2048, "payload bytes per transaction")
	flags.IntVar(&options.V1Every, "v1-every", 4096, "insert a legacy format-v1 block every N transactions")
	flags.IntVar(&options.Rounds, "rounds", 5, "throughput benchmark rounds; median is reported")
	flags.StringVar(&options.JSONPath, "json", "", "write JSON report to this path; JSON is also printed to stdout")
	flags.BoolVar(&options.KeepWorkdir, "keep-workdir", false, "keep the temporary acceptance directory")
	if err := flags.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}

	report, err := RunAcceptance(options)
	if err != nil {
		fmt.Fprintf(os.Stderr, "walcheck failed: %v\n", err)
		os.Exit(1)
	}

	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		fmt.Fprintf(os.Stderr, "encode report: %v\n", err)
		os.Exit(1)
	}

	if options.JSONPath != "" {
		if dir := filepath.Dir(options.JSONPath); dir != "." {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				fmt.Fprintf(os.Stderr, "create report directory: %v\n", err)
				os.Exit(1)
			}
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "marshal report: %v\n", err)
			os.Exit(1)
		}
		data = append(data, '\n')
		if err := os.WriteFile(options.JSONPath, data, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write report: %v\n", err)
			os.Exit(1)
		}
	}

	if !report.Passed {
		os.Exit(2)
	}
}
