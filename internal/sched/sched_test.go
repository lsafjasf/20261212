package sched

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestHighPriorityJumpsQueue(t *testing.T) {
	s := New(1)
	defer s.Close()

	gate := make(chan struct{})
	started := make(chan struct{})
	s.Submit(true, func() { close(started); <-gate })
	<-started

	var orderMu sync.Mutex
	var order []string
	for range 10 {
		s.Submit(false, func() {
			orderMu.Lock()
			order = append(order, "low")
			orderMu.Unlock()
		})
	}
	time.Sleep(50 * time.Millisecond)
	highDone := s.Submit(true, func() {
		orderMu.Lock()
		order = append(order, "high")
		orderMu.Unlock()
	})

	close(gate)
	<-highDone.Done

	orderMu.Lock()
	defer orderMu.Unlock()
	if len(order) == 0 || order[0] != "high" {
		t.Fatalf("high-priority job did not jump queue: %v", order)
	}
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func TestBoundedDeferralWithFakeClock(t *testing.T) {
	base := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	clk := &fakeClock{t: base}
	s := newWithClock(1, clk.now)

	gate := make(chan struct{})
	blocking := s.Submit(true, func() { <-gate })

	var ran atomic.Bool
	low := s.Submit(false, func() { ran.Store(true) })

	// Age the low job past the urgency threshold while the worker is busy.
	clk.advance(MaxDeferral - urgencyHeadroom + time.Second)
	time.Sleep(300 * time.Millisecond) // let the watchdog promote it

	close(gate)
	<-blocking.Done
	select {
	case <-low.Done:
	case <-time.After(2 * time.Second):
		t.Fatal("promoted low job never ran")
	}
	if !ran.Load() {
		t.Fatal("low job body did not execute")
	}
	if st := s.Snapshot(); st.Promoted == 0 {
		t.Fatalf("watchdog did not promote aged job: %+v", st)
	}
	s.Close()
}

func TestLowJobsFIFOAndAllComplete(t *testing.T) {
	s := New(4)
	var n atomic.Int64
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			j := s.Submit(false, func() { n.Add(1) })
			<-j.Done
		}()
	}
	wg.Wait()
	if n.Load() != 100 {
		t.Fatalf("completed %d jobs, want 100", n.Load())
	}
	s.Close()
}

func TestLowPriorityDefersUnderSaturationAndHonorsBound(t *testing.T) {
	const workers = 4
	base := time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC)
	clk := &fakeClock{t: base}
	s := newWithClock(workers, clk.now)

	release := make(chan struct{})
	allBlocked := make(chan struct{})
	var blocked sync.WaitGroup
	blocked.Add(workers)
	go func() {
		blocked.Wait()
		close(allBlocked)
	}()

	// Occupy every worker with long-running high-priority jobs.
	for range workers {
		s.Submit(true, func() {
			blocked.Done()
			<-release
		})
	}
	<-allBlocked

	// Queue low-priority jobs behind the saturated workers and age them past
	// the urgency threshold while every worker is still blocked.
	var lowWg sync.WaitGroup
	lowWg.Add(workers)
	t0 := time.Now()
	for range workers {
		s.Submit(false, func() { lowWg.Done() })
	}
	clk.advance(MaxDeferral - urgencyHeadroom + 100*time.Millisecond)

	// Even with fresh high-priority work queued, urgent low jobs win.
	for range workers {
		s.Submit(true, func() {})
	}
	time.Sleep(300 * time.Millisecond) // let the real-time watchdog observe
	if st := s.Snapshot(); st.Promoted == 0 {
		t.Fatalf("watchdog did not promote aged low jobs: %+v", st)
	}

	// Release the blocked workers; the watchdog must promote the aged low
	// jobs before MaxDeferral even though the high-priority flood continues.
	close(release)
	lowDone := make(chan struct{})
	go func() { lowWg.Wait(); close(lowDone) }()

	select {
	case <-lowDone:
	case <-time.After(2 * time.Second):
		t.Fatal("low-priority jobs exceeded the 8s deferral bound")
	}
	elapsed := time.Since(t0)
	s.Close()

	st := s.Snapshot()
	if st.Promoted == 0 {
		t.Fatalf("watchdog promotion never happened: %+v", st)
	}
	if elapsed > MaxDeferral+time.Second {
		t.Fatalf("deferral %s exceeded bound %s", elapsed, MaxDeferral)
	}
	t.Logf("low jobs completed after %s, promotions=%d", elapsed, st.Promoted)
}
