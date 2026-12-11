package main

import (
	"flag"
	"fmt"
	"os"
	"time"
)

func main() {
	options := scenarioOptions{}
	flag.StringVar(&options.dir, "dir", "", "WAL directory (default: a new temporary directory)")
	flag.IntVar(&options.records, "records", 12000, "total records written by concurrent writers")
	flag.IntVar(&options.writers, "writers", 8, "concurrent writer goroutines")
	flag.IntVar(&options.payloadBytes, "payload-bytes", 96, "bytes per record payload")
	flag.Int64Var(&options.segmentBytes, "segment-bytes", 64<<10, "segment rotation threshold in bytes")
	flag.Int64Var(&options.migrationRateBps, "migration-rate-bps", 16<<20, "shared background migration rate cap in bytes/s (0 = unlimited)")
	flag.DurationVar(&options.switchTimeout, "switch-timeout", 10*time.Second, "maximum online tier cutover duration")
	flag.DurationVar(&options.recoveryTimeout, "recovery-timeout", 15*time.Second, "maximum reopen plus recovery duration")
	flag.DurationVar(&options.switchPoll, "switch-poll", time.Millisecond, "progress poll interval for triggering the switch")
	flag.BoolVar(&options.json, "json", false, "print the machine-readable report as JSON")
	flag.Parse()

	report, err := runScenario(options)
	if err != nil {
		fmt.Fprintf(os.Stderr, "scenario failed: %v\n", err)
		os.Exit(1)
	}
	if options.json {
		if err := printJSONReport(report); err != nil {
			fmt.Fprintf(os.Stderr, "encode report: %v\n", err)
			os.Exit(1)
		}
	} else {
		printHumanReport(report)
	}
	if !report.Pass {
		os.Exit(1)
	}
}
