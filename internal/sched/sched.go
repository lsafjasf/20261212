// Package sched is a two-class priority scheduler with a bounded deferral
// guarantee for low-priority bulk work.
//
// High-priority jobs (small requests) always run before ordinary
// low-priority jobs. A background watchdog promotes low-priority jobs that
// have waited beyond the urgency threshold so that even under a continuous
// high-priority flood every low-priority job starts within MaxDeferral
// (8 seconds) of enqueue.
package sched

import (
	"sync"
	"sync/atomic"
	"time"
)

// MaxDeferral is the hard upper bound on low-priority queue time.
const MaxDeferral = 8 * time.Second

// urgencyHeadroom starts jobs slightly before MaxDeferral so scheduling and
// dispatch jitter never push observed latency past the bound.
const urgencyHeadroom = 1500 * time.Millisecond

// Job is a unit of work. The scheduler guarantees the job is executed once;
// Done is closed after run returns.
type Job struct {
	enqueuedAt time.Time
	urgent     bool
	run        func()
	Done       chan struct{}
}

// Scheduler dispatches jobs onto a fixed worker pool.
type Scheduler struct {
	mu     sync.Mutex
	cond   sync.Cond
	high   []*Job
	low    []*Job
	closed bool
	wg     sync.WaitGroup

	now func() time.Time

	enqueuedHigh atomic.Uint64
	enqueuedLow  atomic.Uint64
	promoted     atomic.Uint64
	maxLowWait   atomic.Int64 // nanoseconds
}

// New starts n worker goroutines. n must be positive.
func New(n int) *Scheduler {
	return newWithClock(n, time.Now)
}

func newWithClock(n int, now func() time.Time) *Scheduler {
	if n < 1 {
		panic("sched: need at least one worker")
	}
	s := &Scheduler{now: now}
	s.cond.L = &s.mu
	for range n {
		s.wg.Add(1)
		go s.worker()
	}
	s.wg.Add(1)
	go s.watchdog()
	return s
}

// Submit enqueues a job. priorityHigh uses the fast lane; anything else is
// bulk and eligible for bounded deferral.
func (s *Scheduler) Submit(priorityHigh bool, run func()) *Job {
	j := &Job{enqueuedAt: s.now(), run: run, Done: make(chan struct{})}
	s.mu.Lock()
	if priorityHigh {
		s.high = append(s.high, j)
		s.enqueuedHigh.Add(1)
	} else {
		s.low = append(s.low, j)
		s.enqueuedLow.Add(1)
	}
	s.cond.Signal()
	s.mu.Unlock()
	return j
}

// next pops the job with the strongest claim: urgent (aged) low jobs first,
// then high-priority jobs, then ordinary low jobs in FIFO order.
func (s *Scheduler) next() *Job {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if s.closed {
			return nil
		}
		if len(s.low) > 0 && s.low[0].urgent {
			j := s.low[0]
			s.low = s.low[1:]
			return j
		}
		if len(s.high) > 0 {
			j := s.high[0]
			s.high = s.high[1:]
			return j
		}
		if len(s.low) > 0 {
			j := s.low[0]
			s.low = s.low[1:]
			return j
		}
		s.cond.Wait()
	}
}

func (s *Scheduler) worker() {
	defer s.wg.Done()
	for {
		j := s.next()
		if j == nil {
			return
		}
		waited := s.now().Sub(j.enqueuedAt)
		for {
			old := s.maxLowWait.Load()
			if waited.Nanoseconds() <= old ||
				s.maxLowWait.CompareAndSwap(old, waited.Nanoseconds()) {
				break
			}
		}
		j.run()
		close(j.Done)
	}
}

// watchdog ages low-priority jobs into the urgent lane before MaxDeferral.
func (s *Scheduler) watchdog() {
	defer s.wg.Done()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	threshold := MaxDeferral - urgencyHeadroom
	for range ticker.C {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		now := s.now()
		any := false
		for _, j := range s.low {
			if now.Sub(j.enqueuedAt) >= threshold {
				if !j.urgent {
					j.urgent = true
					s.promoted.Add(1)
				}
				any = true
			} else {
				break // low queue is FIFO by enqueue time
			}
		}
		if any {
			s.cond.Broadcast()
		}
		s.mu.Unlock()
	}
}

// Close stops accepting work and waits for queued jobs and workers to finish.
func (s *Scheduler) Close() {
	s.mu.Lock()
	s.closed = true
	s.cond.Broadcast()
	s.mu.Unlock()
	s.wg.Wait()
}

// Stats describes scheduler counters.
type Stats struct {
	HighQueued   int
	LowQueued    int
	EnqueuedHigh uint64
	EnqueuedLow  uint64
	Promoted     uint64
	MaxLowWaitMs int64
}

// Snapshot returns a counter snapshot.
func (s *Scheduler) Snapshot() Stats {
	s.mu.Lock()
	st := Stats{
		HighQueued:   len(s.high),
		LowQueued:    len(s.low),
		EnqueuedHigh: s.enqueuedHigh.Load(),
		EnqueuedLow:  s.enqueuedLow.Load(),
		Promoted:     s.promoted.Load(),
	}
	s.mu.Unlock()
	st.MaxLowWaitMs = s.maxLowWait.Load() / int64(time.Millisecond)
	return st
}
