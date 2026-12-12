package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"syscall"
	"time"

	"stackbudget/internal/budget"
)

func main() {
	var (
		address     = flag.String("addr", "unix:///tmp/stackbudget.sock", "data-plane address")
		control     = flag.String("control", "127.0.0.1:19097", "service control address or base URL")
		connections = flag.Int("connections", 100_000, "concurrent connections and requests")
		requests    = flag.Int("requests", 0, "total requests; 0 means one per connection")
		priority    = flag.String("priority", "high", "low, normal, or high")
		class       = flag.String("class", "compact", "compact, standard, or deep")
		workUS      = flag.Int("work-us", 5_000, "simulated work per request in microseconds")
		depth       = flag.Int("depth", -1, "stack probe depth; -1 uses the class maximum")
		timeout     = flag.Duration("timeout", 30*time.Second, "per-connection I/O timeout")
		startDelay  = flag.Duration("start-delay", 500*time.Millisecond, "settle time after all preflights")
		minSuccess  = flag.Float64("min-success", 0.9999, "minimum success rate")
		maxP99      = flag.Duration("max-p99", 180*time.Millisecond, "maximum client p99 latency")
		maxStackMB  = flag.Int64("max-stack-mb", 512, "maximum peak goroutine stack bytes in MiB")
		maxRSSMB    = flag.Int64("max-rss-mb", 0, "maximum process RSS in MiB; 0 disables the check")
		output      = flag.String("json-out", "artifacts/bench.json", "JSON report path; empty disables the file")
		requirePass = flag.Bool("require-pass", true, "exit non-zero when a target is missed")
	)
	flag.Parse()

	if err := raiseFileLimit(); err != nil {
		log.Printf("raise file limit: %v", err)
	}
	p, err := parsePriority(*priority)
	if err != nil {
		log.Fatal(err)
	}
	c, err := budget.ParseClass(*class)
	if err != nil {
		log.Fatal(err)
	}
	if *connections <= 0 {
		log.Fatal("connections must be positive")
	}
	if *requests < 0 {
		log.Fatal("requests must be non-negative")
	}
	if *requests == 0 {
		*requests = *connections
	}
	if *workUS < 0 || *workUS > 65535 {
		log.Fatal("work-us must be in [0,65535]")
	}
	if *depth < -1 || *depth > 255 {
		log.Fatal("depth must be between -1 and 255")
	}

	loadCfg := LoadConfig{
		Address:     *address,
		Connections: *connections,
		Requests:    *requests,
		Priority:    p,
		Class:       c,
		WorkUS:      uint16(*workUS),
		Depth:       *depth,
		Timeout:     *timeout,
		StartDelay:  *startDelay,
	}
	started := time.Now()
	outcomes, loadErrors := runLoad(loadCfg)
	elapsed := time.Since(started)
	stats, statsErr := fetchStats(*control, 5*time.Second)

	report := buildReport(loadCfg, outcomes, loadErrors, stats, statsErr, elapsed, checkConfig{
		minSuccess: *minSuccess,
		maxP99:     *maxP99,
		maxStack:   *maxStackMB << 20,
		maxRSS:     *maxRSSMB << 20,
	})
	if err := writeReport(*output, report); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("success=%.6f p99=%.3fms peak_stack=%.1fMiB peak_rss=%.1fMiB passed=%t\n",
		report.SuccessRate, report.Latency.P99MS,
		float64(report.Server.Memory.PeakStackInuseBytes)/(1<<20),
		float64(report.Server.Memory.PeakRSSBytes)/(1<<20), report.Passed)
	for _, failure := range report.Failures {
		fmt.Fprintf(os.Stderr, "FAIL: %s\n", failure)
	}
	if *requirePass && !report.Passed {
		os.Exit(1)
	}
}

func parsePriority(value string) (budget.Priority, error) {
	switch value {
	case "low":
		return budget.Low, nil
	case "normal":
		return budget.Normal, nil
	case "high":
		return budget.High, nil
	default:
		return 0, fmt.Errorf("unknown priority %q", value)
	}
}

func raiseFileLimit() error {
	var limit syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &limit); err != nil {
		return err
	}
	if limit.Cur >= limit.Max {
		return nil
	}
	limit.Cur = limit.Max
	return syscall.Setrlimit(syscall.RLIMIT_NOFILE, &limit)
}
