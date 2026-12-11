package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sync/atomic"
	"time"

	"github.com/lsafjasf/20261212/clock"
)

type result struct {
	Wakeups             int           `json:"wakeups"`
	BaselineCPU         time.Duration `json:"baseline_cpu_ns"`
	OptimizedCPU        time.Duration `json:"optimized_cpu_ns"`
	BaselineThroughput  float64       `json:"baseline_wakeups_per_sec"`
	OptimizedThroughput float64       `json:"optimized_wakeups_per_sec"`
	ThroughputRatio     float64       `json:"throughput_ratio"`
	BaselineCPUPer100k  time.Duration `json:"baseline_cpu_per_100k_ns"`
	OptimizedCPUPer100k time.Duration `json:"optimized_cpu_per_100k_ns"`
	CPUReduction        float64       `json:"cpu_reduction"`
	InteractiveMissed   uint64        `json:"interactive_missed"`
	MaxInteractiveError time.Duration `json:"max_interactive_error_ns"`
	MaxBatchDelay       time.Duration `json:"max_batch_delay_ns"`
}

func main() {
	n := flag.Int("n", 100_000, "wakeups per measured round")
	rounds := flag.Int("rounds", 3, "measured rounds")
	enforce := flag.Bool("enforce", false, "exit non-zero when targets are missed")
	asJSON := flag.Bool("json", false, "emit JSON")
	flag.Parse()

	if *n <= 0 || *rounds <= 0 {
		fmt.Fprintln(os.Stderr, "n and rounds must be positive")
		os.Exit(2)
	}
	runTimed(*n)
	runScheduler(*n)

	var output result
	output.Wakeups = *n
	for i := 0; i < *rounds; i++ {
		baselineCPU, baselineActive := runTimed(*n)
		optimizedCPU, optimizedActive := runScheduler(*n)
		output.BaselineCPU += baselineCPU
		output.OptimizedCPU += optimizedCPU
		output.BaselineThroughput += float64(*n) / baselineActive.Seconds()
		output.OptimizedThroughput += float64(*n) / optimizedActive.Seconds()
	}
	output.BaselineThroughput /= float64(*rounds)
	output.OptimizedThroughput /= float64(*rounds)
	output.ThroughputRatio = output.OptimizedThroughput / output.BaselineThroughput
	output.BaselineCPUPer100k = per100k(output.BaselineCPU, *rounds, *n)
	output.OptimizedCPUPer100k = per100k(output.OptimizedCPU, *rounds, *n)
	output.CPUReduction = 1 - float64(output.OptimizedCPU)/float64(output.BaselineCPU)
	output.InteractiveMissed, output.MaxInteractiveError, output.MaxBatchDelay = runDeadlineCheck()

	if *asJSON {
		encoded, _ := json.MarshalIndent(output, "", "  ")
		fmt.Println(string(encoded))
	} else {
		printResult(output)
	}
	if *enforce && !passes(output) {
		os.Exit(1)
	}
}

func runTimed(n int) (time.Duration, time.Duration) {
	runtime.GC()
	cpuBefore := processCPU()

	done := make(chan struct{}, n)
	var first, last atomic.Int64
	for i := 0; i < n; i++ {
		time.AfterFunc(0, func() {
			recordActive(&first, &last)
			done <- struct{}{}
		})
	}
	for i := 0; i < n; i++ {
		<-done
	}

	return processCPU() - cpuBefore, activeWindow(&first, &last)
}

func runScheduler(n int) (time.Duration, time.Duration) {
	runtime.GC()
	cfg := clock.DefaultConfig()
	cfg.Mode = clock.ModeCoarse
	scheduler, err := clock.New(cfg)
	if err != nil {
		panic(err)
	}
	defer scheduler.Close()

	var arrived atomic.Int64
	var first, last atomic.Int64
	done := make(chan struct{})
	deadline := time.Now().Add(-time.Second)
	requests := make([]clock.Request, n)
	for i := range requests {
		requests[i] = clock.Request{
			Deadline: deadline,
			Priority: clock.PriorityBatch,
			Callback: func(clock.Event) {
				recordActive(&first, &last)
				if arrived.Add(1) == int64(n) {
					close(done)
				}
			},
		}
	}

	cpuBefore := processCPU()
	if _, err := scheduler.ScheduleMany(requests); err != nil {
		panic(err)
	}
	<-done
	return processCPU() - cpuBefore, activeWindow(&first, &last)
}

func per100k(total time.Duration, rounds, n int) time.Duration {
	if rounds == 0 || n == 0 {
		return 0
	}
	return time.Duration(float64(total) / float64(rounds) * 100_000 / float64(n))
}

func passes(r result) bool {
	return r.InteractiveMissed == 0 &&
		r.MaxInteractiveError <= 20*time.Millisecond &&
		r.MaxBatchDelay <= 800*time.Millisecond &&
		r.ThroughputRatio >= 0.80 &&
		r.CPUReduction >= 0.25
}

func printResult(r result) {
	fmt.Printf("wakeups/round:       %d\n", r.Wakeups)
	fmt.Printf("throughput ratio:    %.3f (%.0f vs %.0f wakeups/s)\n", r.ThroughputRatio, r.OptimizedThroughput, r.BaselineThroughput)
	fmt.Printf("CPU reduction:       %.1f%% (%.3f ms vs %.3f ms per 100k)\n", r.CPUReduction*100, ms(r.OptimizedCPUPer100k), ms(r.BaselineCPUPer100k))
	fmt.Printf("interactive misses:  %d\n", r.InteractiveMissed)
	fmt.Printf("max interactive err: %.3f ms\n", ms(r.MaxInteractiveError))
	fmt.Printf("max batch delay:     %.3f ms\n", ms(r.MaxBatchDelay))
	fmt.Printf("targets:             throughput >= 0.80, CPU reduction >= 25%%, interactive <= 20 ms, batch <= 800 ms\n")
	if passes(r) {
		fmt.Println("acceptance:          PASS")
	} else {
		fmt.Println("acceptance:          FAIL")
	}
}

func ms(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

func recordActive(first, last *atomic.Int64) {
	now := time.Now().UnixNano()
	first.CompareAndSwap(0, now)
	storeMax(last, time.Duration(now))
}

func activeWindow(first, last *atomic.Int64) time.Duration {
	window := time.Duration(last.Load() - first.Load())
	if window <= 0 {
		return time.Nanosecond
	}
	return window
}
