package clock

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrClosed is returned after the scheduler has been closed.
	ErrClosed = errors.New("clock: scheduler is closed")
	// ErrInvalidDeadline is returned for a zero deadline.
	ErrInvalidDeadline = errors.New("clock: deadline must be set")
	// ErrInvalidPriority is returned for an unknown priority.
	ErrInvalidPriority = errors.New("clock: invalid priority")
	// ErrInvalidMode is returned for an unknown mode.
	ErrInvalidMode = errors.New("clock: invalid mode")
)

const (
	dispatchSlice       = 750 * time.Microsecond
	coarseJitterReserve = 20 * time.Millisecond
)

// Scheduler coalesces wakeups onto one timer loop. All heap and stats state is
// owned by that loop, which keeps reads lock-free at the cost of synchronous
// control operations.
type Scheduler struct {
	cfg Config

	commands chan schedulerCommand
	done     chan struct{}

	submitMu  sync.RWMutex
	closeOnce sync.Once
	closed    atomic.Bool
	nextID    atomic.Uint64
}

// New validates cfg and starts the scheduler loop.
func New(cfg Config) (*Scheduler, error) {
	cfg = cfg.withDefaults()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	s := &Scheduler{
		cfg:      cfg,
		commands: make(chan schedulerCommand, 1024),
		done:     make(chan struct{}),
	}
	go s.run()
	return s, nil
}

// Config returns the immutable scheduler configuration.
func (s *Scheduler) Config() Config {
	return s.cfg
}

func (s *Scheduler) run() {
	defer close(s.done)

	high := newJobHeap()
	batch := newJobHeap()
	stats := Stats{
		Mode:                   s.cfg.Mode,
		InteractiveDeadlineSLO: s.cfg.InteractiveSLO,
		BatchDeadlineSLO:       s.cfg.BatchSLO,
	}
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	stopTimer(timer)
	var timerC <-chan time.Time

	for {
		now := time.Now()
		s.dispatchDue(high, &stats, now)
		now = time.Now()
		if high.Len() == 0 || high.items[0].due.After(now) {
			s.dispatchDue(batch, &stats, now)
		}
		stats.Pending = high.Len() + batch.Len()

		next, ok := nextWake(high, batch)
		if !ok {
			stopTimer(timer)
			timerC = nil
		} else {
			delay := next.Sub(time.Now())
			if delay <= 0 {
				timerC = nil
				select {
				case cmd := <-s.commands:
					s.handleCommand(high, batch, &stats, cmd)
					if cmd.kind == commandClose {
						return
					}
				default:
				}
				continue
			}
			timerC = resetTimer(timer, delay)
		}

		select {
		case cmd := <-s.commands:
			s.handleCommand(high, batch, &stats, cmd)
			if cmd.kind == commandClose {
				return
			}
		case <-timerC:
			stats.TimerWakeups++
			timerC = nil
		}
	}
}

func (s *Scheduler) dispatchDue(jobs *jobHeap, stats *Stats, now time.Time) {
	sliceEnd := now.Add(dispatchSlice)
	processed := 0
	for jobs.Len() > 0 {
		next := jobs.items[0]
		now = time.Now()
		if next.due.After(now) {
			return
		}
		item := jobs.pop()
		stats.Dispatched++
		stats.Pending = jobs.Len()

		lateness := now.Sub(item.req.Deadline)
		if lateness < 0 {
			lateness = 0
		}
		switch item.req.Priority {
		case PriorityInteractive:
			stats.InteractiveDispatched++
			if lateness > stats.MaxInteractiveLateness {
				stats.MaxInteractiveLateness = lateness
			}
			if lateness > s.cfg.InteractiveSLO {
				stats.InteractiveMissed++
			}
		case PriorityBatch:
			stats.BatchDispatched++
			if lateness > stats.MaxBatchLateness {
				stats.MaxBatchLateness = lateness
			}
			if lateness > s.cfg.BatchSLO {
				stats.BatchMissed++
			}
		}

		if item.req.Callback != nil {
			s.invoke(item, stats, now, lateness)
		}
		processed++
		if processed%64 == 0 && time.Now().After(sliceEnd) {
			return
		}
	}
}

func nextWake(high, batch *jobHeap) (time.Time, bool) {
	switch {
	case high.Len() == 0 && batch.Len() == 0:
		return time.Time{}, false
	case high.Len() == 0:
		return batch.items[0].due, true
	case batch.Len() == 0:
		return high.items[0].due, true
	case high.items[0].due.Before(batch.items[0].due):
		return high.items[0].due, true
	default:
		return batch.items[0].due, true
	}
}

func (s *Scheduler) invoke(item *job, stats *Stats, now time.Time, lateness time.Duration) {
	defer func() {
		if recover() != nil {
			stats.CallbackPanics++
		}
	}()
	item.req.Callback(Event{
		ID:         item.id,
		Deadline:   item.req.Deadline,
		Dispatched: now,
		Priority:   item.req.Priority,
		Mode:       stats.Mode,
		Lateness:   lateness,
	})
}

func (h *jobHeap) pop() *job {
	item := h.items[0]
	last := len(h.items) - 1
	h.Swap(0, last)
	h.items[last] = nil
	h.items = h.items[:last]
	delete(h.index, item.id)
	down(h, 0, last)
	return item
}

func down(h *jobHeap, i0, n int) bool {
	i := i0
	for {
		j1 := 2*i + 1
		if j1 >= n || j1 < 0 {
			break
		}
		j := j1
		if j2 := j1 + 1; j2 < n && h.Less(j2, j1) {
			j = j2
		}
		if !h.Less(j, i) {
			break
		}
		h.Swap(i, j)
		i = j
	}
	return i > i0
}

func stopTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
}

func resetTimer(timer *time.Timer, delay time.Duration) <-chan time.Time {
	stopTimer(timer)
	timer.Reset(delay)
	return timer.C
}
