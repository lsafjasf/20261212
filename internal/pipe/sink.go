package pipe

import (
	"sync"
	"sync/atomic"
	"time"
)

// Metrics collects per-sink write latencies and counters.
type Metrics struct {
	mu        sync.Mutex
	Latencies []time.Duration
	Writes    atomic.Int64
	Spilled   atomic.Int64
}

func (m *Metrics) record(d time.Duration) {
	m.mu.Lock()
	m.Latencies = append(m.Latencies, d)
	m.mu.Unlock()
	m.Writes.Add(1)
}

// Snapshot returns a copy of all recorded write latencies.
func (m *Metrics) Snapshot() []time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]time.Duration(nil), m.Latencies...)
}

// Sink buffers results for one receiver and writes them out through a
// single dedicated goroutine, which is what guarantees per-receiver
// ordering, no duplicate writes, and no cross-receiver interleaving.
type Sink struct {
	Name string
	Tier Tier

	out    Receiver
	budget *Budget
	spill  *Spill
	Met    *Metrics

	queue chan *Result // cap == budget.TotalSlots()

	mu       sync.Mutex
	paused   bool
	resumeCh chan struct{}

	quota    atomic.Int64 // current in-memory slot allowance
	inflight atomic.Int64 // results currently held in memory
	writes   atomic.Int64 // total completed writes (for drain-rate EWMA)
	nextSeq  atomic.Uint64

	closed atomic.Bool
	done   chan struct{}
	exited chan struct{}
}

func newSink(name string, tier Tier, out Receiver, b *Budget, spill *Spill, floor int64) *Sink {
	s := &Sink{
		Name:     name,
		Tier:     tier,
		out:      out,
		budget:   b,
		spill:    spill,
		Met:      &Metrics{},
		queue:    make(chan *Result, b.TotalSlots()),
		resumeCh: make(chan struct{}),
		done:     make(chan struct{}),
		exited:   make(chan struct{}),
	}
	if floor > b.TotalSlots() {
		floor = b.TotalSlots()
	}
	s.quota.Store(floor)
	go s.writeLoop()
	return s
}

// Enqueue routes one result into the sink. It never blocks the caller:
// results that exceed the current quota (or arrive while paused, or behind
// spilled backlog to preserve order) go to the on-disk spill instead.
func (s *Sink) Enqueue(r *Result) {
	s.mu.Lock()
	if s.paused || s.spill.Len() > 0 || s.inflight.Load() >= s.quota.Load() {
		if err := s.spill.Append(r); err == nil {
			s.Met.Spilled.Add(1)
		}
		s.mu.Unlock()
		return
	}
	if !s.budget.Acquire(1) { // pool momentarily exhausted: spill instead
		if err := s.spill.Append(r); err == nil {
			s.Met.Spilled.Add(1)
		}
		s.mu.Unlock()
		return
	}
	s.inflight.Add(1)
	s.queue <- r
	s.mu.Unlock()
}

// refill moves spilled results back into memory while quota allows.
// Called by the writer after each write, on resume, and periodically.
func (s *Sink) refill() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.spill.Len() > 0 && s.inflight.Load() < s.quota.Load() {
		r, err := s.spill.Next()
		if err != nil {
			return
		}
		if !s.budget.Acquire(1) {
			return
		}
		s.inflight.Add(1)
		s.queue <- r
	}
}

func (s *Sink) waitIfPaused() bool {
	s.mu.Lock()
	for s.paused {
		ch := s.resumeCh
		s.mu.Unlock()
		select {
		case <-ch:
		case <-s.done:
			return false
		}
		s.mu.Lock()
	}
	s.mu.Unlock()
	return true
}

func (s *Sink) writeLoop() {
	defer close(s.exited)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case r := <-s.queue:
			if !s.waitIfPaused() {
				return
			}
			if err := s.out.Write(r); err == nil {
				s.Met.record(time.Since(r.EnqueuedAt))
			}
			s.writes.Add(1)
			s.budget.Release(1)
			s.inflight.Add(-1)
			s.refill()
		case <-tick.C:
			s.refill()
		case <-s.done:
			return
		}
	}
}

// Pause stops writing for this sink; new results spill to disk.
func (s *Sink) Pause() {
	s.mu.Lock()
	s.paused = true
	s.mu.Unlock()
}

// Resume restarts writing and triggers a spill refill.
func (s *Sink) Resume() {
	s.mu.Lock()
	if s.paused {
		s.paused = false
		close(s.resumeCh)
		s.resumeCh = make(chan struct{})
	}
	s.mu.Unlock()
	s.refill()
}

// Paused reports whether the sink is currently paused.
func (s *Sink) Paused() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.paused
}

// SetQuota adjusts the sink's in-memory slot allowance at runtime.
func (s *Sink) SetQuota(n int64) { s.quota.Store(n) }

// Quota returns the current allowance.
func (s *Sink) Quota() int64 { return s.quota.Load() }

// Backlog returns queued plus spilled results.
func (s *Sink) Backlog() int64 { return s.inflight.Load() + s.spill.Len() }

// Emitted returns how many results were ever routed to this sink.
func (s *Sink) Emitted() int64 { return int64(s.nextSeq.Load()) }

// Close drains the sink completely and stops the writer goroutine.
func (s *Sink) Close() {
	s.closed.Store(true)
	s.Resume() // a paused sink must still drain on shutdown
	for s.inflight.Load() > 0 || s.spill.Len() > 0 {
		s.refill()
		time.Sleep(5 * time.Millisecond)
	}
	close(s.done)
	<-s.exited
	s.spill.Close()
}
