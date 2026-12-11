package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

func startEngine(t *testing.T, config Config) *Engine {
	t.Helper()
	engine := New(config)
	engine.Start(context.Background())
	t.Cleanup(func() { _ = engine.Close() })
	return engine
}

func waitDone(t *testing.T, done <-chan struct{}, timeout time.Duration) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatal("job did not complete before timeout")
	}
}

func waitLockOwner(t *testing.T, engine *Engine, lockName, owner string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		metrics, err := engine.Snapshot(context.Background())
		if err != nil {
			t.Fatalf("snapshot: %v", err)
		}
		if metrics.Locks[lockName] == owner {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("lock %q was not acquired by %q", lockName, owner)
}

func TestScopeTogglesPreserveExactlyOnceAndOwnership(t *testing.T) {
	engine := startEngine(t, Config{Workers: 2, LowPriorityDeadline: 2 * time.Second})

	const jobCount = 64
	handles := make(chan (<-chan struct{}), jobCount)
	submitErrors := make(chan error, jobCount)
	var submitters sync.WaitGroup
	for i := 0; i < jobCount; i++ {
		submitters.Add(1)
		go func(index int) {
			defer submitters.Done()
			priority := PriorityLow
			switch {
			case index%8 == 0:
				priority = PriorityHigh
			case index%3 == 0:
				priority = PriorityNormal
			}
			steps := make([]Step, 0, 12)
			for group := 0; group < 6; group++ {
				steps = append(steps,
					Step{Name: "free", Work: 300 * time.Microsecond},
					Step{Name: "locked", Lock: "hot", Release: true, Work: 300 * time.Microsecond},
				)
			}
			done, err := engine.Submit(context.Background(), JobSpec{
				ID:       fmt.Sprintf("job-%03d", index),
				Priority: priority,
				Steps:    steps,
			})
			if err != nil {
				submitErrors <- err
				return
			}
			handles <- done
		}(i)
	}

	toggleErrors := make(chan error, 1)
	var toggler sync.WaitGroup
	toggler.Add(1)
	go func() {
		defer toggler.Done()
		for i := 0; i < 1000; i++ {
			if err := engine.SetInheritanceScope(context.Background(), ScopeAll); err != nil {
				toggleErrors <- err
				return
			}
			if err := engine.SetInheritanceScope(context.Background(), ScopeOff); err != nil {
				toggleErrors <- err
				return
			}
		}
	}()

	submitters.Wait()
	close(handles)
	close(submitErrors)
	for err := range submitErrors {
		t.Fatalf("submit: %v", err)
	}
	doneCount := 0
	for done := range handles {
		waitDone(t, done, 5*time.Second)
		doneCount++
	}
	if doneCount != jobCount {
		t.Fatalf("completed handles = %d, want %d", doneCount, jobCount)
	}
	toggler.Wait()
	select {
	case err := <-toggleErrors:
		t.Fatalf("set scope: %v", err)
	default:
	}

	metrics, err := engine.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if metrics.CompletedJobs != jobCount {
		t.Fatalf("completed jobs = %d, want %d", metrics.CompletedJobs, jobCount)
	}
	if metrics.ExecutedSteps != jobCount*12 {
		t.Fatalf("executed steps = %d, want %d", metrics.ExecutedSteps, jobCount*12)
	}
	if metrics.DuplicateExecutions != 0 {
		t.Fatalf("duplicate executions = %d, want 0", metrics.DuplicateExecutions)
	}
	if metrics.LockOwnershipErrors != 0 {
		t.Fatalf("lock ownership errors = %d, want 0", metrics.LockOwnershipErrors)
	}
	if metrics.ScopeChanges != 2000 {
		t.Fatalf("scope changes = %d, want 2000", metrics.ScopeChanges)
	}
	if len(metrics.Locks) != 0 {
		t.Fatalf("locks still owned after completion: %v", metrics.Locks)
	}
}

func TestInheritanceBoundsHighPriorityWaitBehindLowHolder(t *testing.T) {
	offLatency, _ := runInheritanceScenario(t, ScopeOff)
	onLatency, _ := runInheritanceScenario(t, ScopeBackground)

	if offLatency <= 95*time.Millisecond {
		t.Fatalf("inheritance-off latency = %v, scenario did not reproduce contention", offLatency)
	}
	if onLatency > 95*time.Millisecond {
		t.Fatalf("inheritance-on p99 latency = %v, want <= 95ms", onLatency)
	}
}

func runInheritanceScenario(t *testing.T, scope InheritanceScope) (time.Duration, Metrics) {
	t.Helper()
	engine := startEngine(t, Config{Workers: 2, LowPriorityDeadline: 5 * time.Second})
	if err := engine.SetInheritanceScope(context.Background(), scope); err != nil {
		t.Fatalf("set scope: %v", err)
	}

	lowDone, err := engine.Submit(context.Background(), JobSpec{
		ID:       "background-critical",
		Priority: PriorityLow,
		Steps: []Step{
			{Name: "hold", Lock: "hot", Work: 50 * time.Millisecond},
			{Name: "continue-1", Work: time.Millisecond},
			{Name: "continue-2", Work: time.Millisecond},
			{Name: "release", Release: true, Work: time.Millisecond},
		},
	})
	if err != nil {
		t.Fatalf("submit low job: %v", err)
	}
	waitLockOwner(t, engine, "hot", "background-critical")

	for i := 0; i < 300; i++ {
		_, err := engine.Submit(context.Background(), JobSpec{
			ID:       fmt.Sprintf("filler-%03d", i),
			Priority: PriorityNormal,
			Steps:    []Step{{Work: 2 * time.Millisecond}},
		})
		if err != nil {
			t.Fatalf("submit filler: %v", err)
		}
	}
	time.Sleep(60 * time.Millisecond)

	started := time.Now()
	highDone, err := engine.Submit(context.Background(), JobSpec{
		ID:       "high-request",
		Priority: PriorityHigh,
		Steps:    []Step{{Lock: "hot", Release: true, Work: time.Millisecond}},
	})
	if err != nil {
		t.Fatalf("submit high job: %v", err)
	}
	waitDone(t, highDone, 3*time.Second)
	latency := time.Since(started)
	waitDone(t, lowDone, 3*time.Second)

	metrics, err := engine.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if metrics.LockOwnershipErrors != 0 {
		t.Fatalf("lock ownership errors = %d", metrics.LockOwnershipErrors)
	}
	if metrics.DuplicateExecutions != 0 {
		t.Fatalf("duplicate executions = %d", metrics.DuplicateExecutions)
	}
	return latency, metrics
}

func TestLowPriorityCompletesBeforeDeadline(t *testing.T) {
	engine := startEngine(t, Config{Workers: 2, LowPriorityDeadline: 300 * time.Millisecond})
	for i := 0; i < 200; i++ {
		_, err := engine.Submit(context.Background(), JobSpec{
			ID:       fmt.Sprintf("high-%03d", i),
			Priority: PriorityHigh,
			Steps:    []Step{{Work: 5 * time.Millisecond}},
		})
		if err != nil {
			t.Fatalf("submit high job: %v", err)
		}
	}

	started := time.Now()
	lowDone, err := engine.Submit(context.Background(), JobSpec{
		ID:       "late-low",
		Priority: PriorityLow,
		Steps:    []Step{{Work: time.Millisecond}},
	})
	if err != nil {
		t.Fatalf("submit low job: %v", err)
	}
	waitDone(t, lowDone, time.Second)
	latency := time.Since(started)
	if latency >= 300*time.Millisecond {
		t.Fatalf("low-priority latency = %v, want below 300ms deadline", latency)
	}
}

func TestWorkerCountIsCappedAtTwoCores(t *testing.T) {
	engine := startEngine(t, Config{Workers: 8})
	metrics, err := engine.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if metrics.Workers != 2 || metrics.CPUParallelismLimit != 2 {
		t.Fatalf("workers=%d cpu_limit=%d, want 2", metrics.Workers, metrics.CPUParallelismLimit)
	}
}

func TestRejectsInvalidScope(t *testing.T) {
	engine := startEngine(t, Config{})
	err := engine.SetInheritanceScope(context.Background(), InheritanceScope(99))
	if !errors.Is(err, ErrInvalidScope) {
		t.Fatalf("error = %v, want ErrInvalidScope", err)
	}
}

func TestHighPriorityP99UnderScopeChurn(t *testing.T) {
	engine := startEngine(t, Config{Workers: 2, LowPriorityDeadline: 5 * time.Second})
	if err := engine.SetInheritanceScope(context.Background(), ScopeAll); err != nil {
		t.Fatalf("set scope: %v", err)
	}

	toggleErrors := make(chan error, 1)
	var toggler sync.WaitGroup
	toggler.Add(1)
	go func() {
		defer toggler.Done()
		for i := 0; i < 1000; i++ {
			if err := engine.SetInheritanceScope(context.Background(), ScopeOff); err != nil {
				toggleErrors <- err
				return
			}
			if err := engine.SetInheritanceScope(context.Background(), ScopeAll); err != nil {
				toggleErrors <- err
				return
			}
		}
	}()

	const requestCount = 1000
	handles := make([]<-chan struct{}, 0, requestCount)
	pace := time.NewTicker(time.Millisecond)
	defer pace.Stop()
	for i := 0; i < requestCount; i++ {
		<-pace.C
		done, err := engine.Submit(context.Background(), JobSpec{
			ID:       fmt.Sprintf("high-%04d", i),
			Priority: PriorityHigh,
			Steps:    []Step{{Lock: "hot", Release: true, Work: 50 * time.Microsecond}},
		})
		if err != nil {
			t.Fatalf("submit high request: %v", err)
		}
		handles = append(handles, done)
	}
	for _, done := range handles {
		waitDone(t, done, 5*time.Second)
	}
	toggler.Wait()
	select {
	case err := <-toggleErrors:
		t.Fatalf("set scope: %v", err)
	default:
	}

	metrics, err := engine.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if metrics.HighPrioritySamples != requestCount {
		t.Fatalf("high-priority samples = %d, want %d", metrics.HighPrioritySamples, requestCount)
	}
	t.Logf("high-priority p99=%v over %d samples", metrics.HighPriorityP99, metrics.HighPrioritySamples)
	if metrics.HighPriorityP99 > 95*time.Millisecond {
		t.Fatalf("high-priority p99 = %v, want <= 95ms", metrics.HighPriorityP99)
	}
	if metrics.DuplicateExecutions != 0 || metrics.LockOwnershipErrors != 0 {
		t.Fatalf("invariants violated: duplicate=%d ownership=%d",
			metrics.DuplicateExecutions, metrics.LockOwnershipErrors)
	}
}
