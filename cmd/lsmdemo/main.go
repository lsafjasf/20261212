package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
)

func main() {
	var (
		mode       = flag.String("mode", "bench", "bench or verify")
		dir        = flag.String("dir", "./tmp/lsmdemo", "data directory")
		writes     = flag.Int("writes", 3201, "number of unique writes")
		writers    = flag.Int("writers", 8, "concurrent writers")
		valueBytes = flag.Int("value-bytes", 128, "value size")
		confirmers = flag.Int("confirmers", 4, "concurrent confirmation readers")
		fresh      = flag.Bool("fresh", true, "remove the data directory before running")
	)
	flag.Parse()
	if *mode != "bench" && *mode != "verify" {
		fmt.Fprintln(os.Stderr, "mode must be bench or verify")
		os.Exit(2)
	}
	if *writes <= 0 || *writers <= 0 || *valueBytes < 0 {
		fmt.Fprintln(os.Stderr, "invalid workload size")
		os.Exit(2)
	}
	if *fresh {
		if err := os.RemoveAll(*dir); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
	report, err := runWorkload(runConfig{
		Dir:        *dir,
		Writes:     *writes,
		Writers:    *writers,
		Confirmers: *confirmers,
		ValueBytes: *valueBytes,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	report.Mode = *mode
	report.Dir = *dir
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	fmt.Fprintf(os.Stderr,
		"writes=%d persisted=%d duplicates=%d false_success=%d duplicate_apps=%d p99=%s recovery=%s memory=%d\n",
		report.Writes, report.Persisted, report.Duplicates,
		report.FalseSuccess, report.DuplicateApplications,
		reportWriteP99(report), reportRecovery(report), report.PeakMemoryBytes)
	if *mode == "verify" && !report.passed() {
		os.Exit(1)
	}
}

func reportWriteP99(r report) string {
	return fmt.Sprintf("%.3fms", float64(r.WriteP99Nanos)/1e6)
}

func reportRecovery(r report) string {
	return fmt.Sprintf("%.3fms", r.RecoveryMS)
}
