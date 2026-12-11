package pipe

import (
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// Router dispatches results to per-receiver sinks and rebalances the
// shared in-memory quota across sinks at runtime.
type Router struct {
	budget *Budget
	dir    string
	floor  int64

	mu     sync.RWMutex
	sinks  map[string]*Sink
	rates  map[string]*rateTracker
	nextID atomic.Uint64

	stopRebalance chan struct{}
	rebalancerWg  sync.WaitGroup
}

type rateTracker struct {
	ewma float64 // writes/sec
	last int64
}

// NewRouter creates a router with a global memory budget of maxBytes.
func NewRouter(maxBytes int64, spillDir string) *Router {
	b := NewBudget(maxBytes)
	return &Router{
		budget:        b,
		dir:           spillDir,
		floor:         256,
		sinks:         map[string]*Sink{},
		rates:         map[string]*rateTracker{},
		stopRebalance: make(chan struct{}),
	}
}

// Budget exposes the global budget for reporting.
func (r *Router) Budget() *Budget { return r.budget }

// Register adds a receiver with the given tier.
func (r *Router) Register(name string, tier Tier, out Receiver) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.sinks[name]; ok {
		return fmt.Errorf("receiver %q already registered", name)
	}
	sp, err := OpenSpill(filepath.Join(r.dir, "spill"), name)
	if err != nil {
		return err
	}
	r.sinks[name] = newSink(name, tier, out, r.budget, sp, r.floor)
	r.rates[name] = &rateTracker{}
	return nil
}

// Sink returns the named sink (for pause/resume control).
func (r *Router) Sink(name string) *Sink {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.sinks[name]
}

// Emit routes one result to its receiver's sink.
func (r *Router) Emit(receiver string, payload []byte) error {
	r.mu.RLock()
	s, ok := r.sinks[receiver]
	r.mu.RUnlock()
	if !ok {
		return fmt.Errorf("unknown receiver %q", receiver)
	}
	s.Enqueue(&Result{
		ID:         r.nextID.Add(1),
		Receiver:   receiver,
		Seq:        s.nextSeq.Add(1),
		Payload:    payload,
		EnqueuedAt: time.Now(),
	})
	return nil
}

// StartRebalancer launches runtime quota reallocation at the given interval.
func (r *Router) StartRebalancer(interval time.Duration) {
	r.rebalancerWg.Add(1)
	go func() {
		defer r.rebalancerWg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				r.rebalance(interval)
			case <-r.stopRebalance:
				return
			}
		}
	}()
}

// rebalance reallocates the shared slot pool across sinks based on
// observed drain rates, so a slow receiver converges to the floor quota
// and cannot occupy the whole result channel.
func (r *Router) rebalance(dt time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()

	total := r.budget.TotalSlots()
	floor := r.floor
	if n := int64(len(r.sinks)); n*floor > total {
		floor = total / n
	}

	// Update drain-rate EWMA per sink.
	for name, s := range r.sinks {
		rt := r.rates[name]
		cur := s.writes.Load()
		inst := float64(cur-rt.last) / dt.Seconds()
		rt.last = cur
		if rt.ewma == 0 {
			rt.ewma = inst
		} else {
			rt.ewma = 0.5*rt.ewma + 0.5*inst
		}
	}

	// Weight: paused sinks get the floor only; others are weighted by
	// drain rate plus a backlog term so starved sinks can catch up.
	weights := map[string]float64{}
	var sum float64
	for name, s := range r.sinks {
		if s.Paused() {
			continue
		}
		w := r.rates[name].ewma + 1
		if bl := float64(s.Backlog()); bl > 0 {
			w += bl / 64
		}
		weights[name] = w
		sum += w
	}

	remaining := total - int64(len(r.sinks))*floor
	for name, s := range r.sinks {
		quota := floor
		if w, ok := weights[name]; ok && sum > 0 {
			quota += int64(w / sum * float64(remaining))
		}
		s.SetQuota(quota)
	}
}

// Close stops the rebalancer and drains all sinks.
func (r *Router) Close() {
	close(r.stopRebalance)
	r.rebalancerWg.Wait()
	r.mu.RLock()
	sinks := make([]*Sink, 0, len(r.sinks))
	for _, s := range r.sinks {
		sinks = append(sinks, s)
	}
	r.mu.RUnlock()
	for _, s := range sinks {
		s.Close()
	}
}
