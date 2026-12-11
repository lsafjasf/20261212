package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"time"

	"github.com/lsafjasf/20261212/scheduler"
)

const (
	scopeCycles        = 1000
	highRequestCount   = 1000
	highRequestSpacing = 7 * time.Millisecond
	scopeOffSpacing    = 100 * time.Microsecond
	scopeAllSpacing    = 6 * time.Millisecond
)

type report struct {
	ScopeActivations      int      `json:"scope_activations"`
	ScopeRevocations      int      `json:"scope_revocations"`
	HighRequests          int      `json:"high_requests"`
	DuplicateExecutions   int64    `json:"duplicate_executions"`
	LockOwnershipErrors   int64    `json:"lock_ownership_errors"`
	HighPriorityP99MS     float64  `json:"high_priority_p99_ms"`
	LowPriorityDelayMS    float64  `json:"low_priority_delay_ms"`
	LowPriorityDeadlineMS float64  `json:"low_priority_deadline_ms"`
	CPUCoresPeak          float64  `json:"cpu_cores_peak"`
	CPUParallelismLimit   int      `json:"cpu_parallelism_limit"`
	Pass                  bool     `json:"pass"`
	Failures              []string `json:"failures,omitempty"`
}

func main() {
	result, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	_ = encoder.Encode(result)
	if !result.Pass {
		os.Exit(1)
	}
}

func run() (report, error) {
	parallelism := runtime.NumCPU()
	if parallelism > scheduler.MaxWorkers {
		parallelism = scheduler.MaxWorkers
	}
	runtime.GOMAXPROCS(parallelism)

	engine := scheduler.New(scheduler.Config{
		Workers:             parallelism,
		LowPriorityDeadline: 7 * time.Second,
	})
	engine.Start(context.Background())
	defer engine.Close()
	sampler := startCPUSampler(20 * time.Millisecond)
	defer sampler.Stop()

	backgroundDone, err := engine.Submit(context.Background(), scheduler.JobSpec{
		ID:       "background-critical",
		Priority: scheduler.PriorityLow,
		Steps: []scheduler.Step{
			{Name: "acquire", Lock: "hot", Work: 5 * time.Millisecond},
			{Name: "hold-1", Work: 5 * time.Millisecond},
			{Name: "hold-2", Work: 5 * time.Millisecond},
			{Name: "release", Release: true, Work: 5 * time.Millisecond},
		},
	})
	if err != nil {
		return report{}, fmt.Errorf("submit background job: %w", err)
	}

	for index := 0; index < 2; index++ {
		steps := make([]scheduler.Step, 2000)
		for step := range steps {
			steps[step] = scheduler.Step{Work: 4 * time.Millisecond}
		}
		if _, err := engine.Submit(context.Background(), scheduler.JobSpec{
			ID:       fmt.Sprintf("normal-filler-%d", index),
			Priority: scheduler.PriorityNormal,
			Steps:    steps,
		}); err != nil {
			return report{}, fmt.Errorf("submit filler job: %w", err)
		}
	}

	lowStarted := time.Now()
	lowDone, err := engine.Submit(context.Background(), scheduler.JobSpec{
		ID:       "late-low",
		Priority: scheduler.PriorityLow,
		Steps:    []scheduler.Step{{Work: time.Millisecond}},
	})
	if err != nil {
		return report{}, fmt.Errorf("submit low-priority job: %w", err)
	}
	lowLatency := make(chan time.Duration, 1)
	go func() {
		<-lowDone
		lowLatency <- time.Since(lowStarted)
	}()

	toggleDone := make(chan error, 1)
	go func() {
		for i := 0; i < scopeCycles; i++ {
			if err := engine.SetInheritanceScope(context.Background(), scheduler.ScopeOff); err != nil {
				toggleDone <- err
				return
			}
			time.Sleep(scopeOffSpacing)
			if err := engine.SetInheritanceScope(context.Background(), scheduler.ScopeAll); err != nil {
				toggleDone <- err
				return
			}
			time.Sleep(scopeAllSpacing)
		}
		toggleDone <- nil
	}()

	highDone := make([]<-chan struct{}, 0, highRequestCount)
	for index := 0; index < highRequestCount; index++ {
		if index > 0 {
			time.Sleep(highRequestSpacing)
		}
		done, err := engine.Submit(context.Background(), scheduler.JobSpec{
			ID:       fmt.Sprintf("high-request-%04d", index),
			Priority: scheduler.PriorityHigh,
			Steps:    []scheduler.Step{{Lock: "hot", Release: true, Work: 500 * time.Microsecond}},
		})
		if err != nil {
			return report{}, fmt.Errorf("submit high request %d: %w", index, err)
		}
		highDone = append(highDone, done)
	}

	for index, done := range highDone {
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			return report{}, fmt.Errorf("high request %d did not complete", index)
		}
	}
	var delay time.Duration
	select {
	case delay = <-lowLatency:
	case <-time.After(9 * time.Second):
		return report{}, fmt.Errorf("low-priority job did not complete before deadline")
	}
	if err := <-toggleDone; err != nil {
		return report{}, fmt.Errorf("switch inheritance scope: %w", err)
	}
	select {
	case <-backgroundDone:
	case <-time.After(2 * time.Second):
		return report{}, fmt.Errorf("background critical section did not complete")
	}

	cpuPeak := sampler.Stop()
	metrics, err := engine.Snapshot(context.Background())
	if err != nil {
		return report{}, fmt.Errorf("snapshot metrics: %w", err)
	}

	result := report{
		ScopeActivations:      scopeCycles,
		ScopeRevocations:      scopeCycles,
		HighRequests:          len(highDone),
		DuplicateExecutions:   metrics.DuplicateExecutions,
		LockOwnershipErrors:   metrics.LockOwnershipErrors,
		HighPriorityP99MS:     milliseconds(metrics.HighPriorityP99),
		LowPriorityDelayMS:    milliseconds(delay),
		LowPriorityDeadlineMS: milliseconds(metrics.LowPriorityDeadline),
		CPUCoresPeak:          cpuPeak,
		CPUParallelismLimit:   metrics.CPUParallelismLimit,
	}
	result.Pass = true
	if result.HighRequests != highRequestCount {
		result.Failures = append(result.Failures, "high request count mismatch")
	}
	if result.DuplicateExecutions != 0 {
		result.Failures = append(result.Failures, "duplicate executions detected")
	}
	if result.LockOwnershipErrors != 0 {
		result.Failures = append(result.Failures, "lock ownership errors detected")
	}
	if metrics.ScopeChanges != 2*scopeCycles {
		result.Failures = append(result.Failures, "scope change count mismatch")
	}
	if metrics.HighPrioritySamples < highRequestCount {
		result.Failures = append(result.Failures, "high-priority sample count too low")
	}
	if metrics.HighPriorityP99 > 95*time.Millisecond {
		result.Failures = append(result.Failures, "high-priority p99 exceeds 95ms")
	}
	if delay > metrics.LowPriorityDeadline {
		result.Failures = append(result.Failures, "low-priority delay exceeds deadline")
	}
	if cpuPeak > float64(result.CPUParallelismLimit) {
		result.Failures = append(result.Failures, "CPU peak exceeds two cores")
	}
	result.Pass = len(result.Failures) == 0
	return result, nil
}

func milliseconds(value time.Duration) float64 {
	return float64(value) / float64(time.Millisecond)
}
