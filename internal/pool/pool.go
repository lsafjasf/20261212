package pool

import (
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
)

const shardCount = 12

type classShard struct {
	mu      sync.Mutex
	partial *slab
}

// Pool uses independent shard locks for the allocation hot path. Quota
// reservation and RSS accounting stay atomic, while slab lists are per shard.
type Pool struct {
	cfgMu sync.Mutex
	cfg   Config

	gensMu sync.Mutex
	gens   []*generation
	active atomic.Pointer[generation]

	shards   [len(classSizes)][shardCount]classShard
	shardSeq [len(classSizes)]atomic.Uint32

	mapMu sync.Mutex
	slabs map[*slab]struct{}

	mapped     atomic.Int64
	committed  atomic.Int64
	peakMapped atomic.Int64
	closed     atomic.Bool

	notifyMu sync.Mutex
	waitCh   chan struct{}
	waiters  atomic.Int64

	nextGeneration atomic.Uint64
	nextAllocation atomic.Uint64
	nextSlab       atomic.Uint32

	liveBlocks       atomic.Uint64
	liveBytes        atomic.Int64
	allocations      atomic.Uint64
	releases         atomic.Uint64
	failures         atomic.Uint64
	reconfigurations atomic.Uint64
	allocationWaits  atomic.Uint64
}

func New(cfg Config) (*Pool, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	p := &Pool{
		cfg:    cfg,
		slabs:  make(map[*slab]struct{}),
		waitCh: make(chan struct{}),
	}
	p.nextGeneration.Store(1)
	p.committed.Store(cfg.CommittedCapacity)
	first := &generation{
		id:        1,
		smallCap:  cfg.SmallCapacity,
		largeCap:  cfg.LargeCapacity,
		threshold: cfg.SmallThreshold,
	}
	first.refs.Store(1)
	p.active.Store(first)
	p.gens = []*generation{first}
	return p, nil
}

func (p *Pool) Reconfigure(cfg Config) (uint64, error) {
	p.cfgMu.Lock()
	defer p.cfgMu.Unlock()

	if p.closed.Load() {
		return 0, ErrClosed
	}
	current := p.active.Load()
	if current == nil {
		return 0, ErrClosed
	}
	if cfg.SmallCapacity == 0 && cfg.LargeCapacity == 0 {
		cfg.SmallCapacity = current.smallCap
		cfg.LargeCapacity = current.largeCap
	}
	if cfg.SmallThreshold == 0 {
		cfg.SmallThreshold = current.threshold
	}
	if cfg.CommittedCapacity == 0 {
		cfg.CommittedCapacity = p.cfg.CommittedCapacity
	}
	if cfg.CommittedCapacity < p.mapped.Load() {
		return 0, fmt.Errorf("%w: committed capacity is below mapped memory", ErrInvalidConfig)
	}
	if err := cfg.Validate(); err != nil {
		return 0, err
	}

	id := p.nextGeneration.Add(1)
	next := &generation{
		id:        id,
		smallCap:  cfg.SmallCapacity,
		largeCap:  cfg.LargeCapacity,
		threshold: cfg.SmallThreshold,
	}
	next.refs.Store(1)

	p.gensMu.Lock()
	p.cfg = cfg
	p.committed.Store(cfg.CommittedCapacity)
	p.gens = append(p.gens, next)
	old := p.active.Swap(next)
	if old != nil {
		old.refs.Add(-1)
	}
	p.pruneGenerationsLocked()
	p.gensMu.Unlock()
	p.reconfigurations.Add(1)
	p.notify()
	return id, nil
}

func (p *Pool) Stats() Stats {
	p.cfgMu.Lock()
	cfg := p.cfg
	p.cfgMu.Unlock()

	p.gensMu.Lock()
	gens := append([]*generation(nil), p.gens...)
	active := p.active.Load()
	p.gensMu.Unlock()

	stats := Stats{
		Config:           cfg,
		GenerationCount:  len(gens),
		LiveBlocks:       p.liveBlocks.Load(),
		LiveBytes:        p.liveBytes.Load(),
		MappedBytes:      p.mapped.Load(),
		PeakMappedBytes:  p.peakMapped.Load(),
		Allocations:      p.allocations.Load(),
		Releases:         p.releases.Load(),
		Failures:         p.failures.Load(),
		Reconfigurations: p.reconfigurations.Load(),
		AllocationWaits:  p.allocationWaits.Load(),
	}
	if active != nil {
		stats.ActiveGeneration = active.id
	}
	for _, gen := range gens {
		small := gen.smallLive.Load()
		large := gen.largeLive.Load()
		stats.SmallLiveBytes += small
		stats.LargeLiveBytes += large
		if gen != active {
			stats.RetiredLiveBytes += small + large
		}
	}
	p.mapMu.Lock()
	stats.SlabCount = len(p.slabs)
	p.mapMu.Unlock()
	return stats
}

func (p *Pool) Close() {
	if !p.closed.CompareAndSwap(false, true) {
		return
	}
	p.active.Store(nil)
	p.notify()

	p.mapMu.Lock()
	slabs := make([]*slab, 0, len(p.slabs))
	for s := range p.slabs {
		slabs = append(slabs, s)
	}
	p.slabs = make(map[*slab]struct{})
	p.mapped.Store(0)
	p.mapMu.Unlock()
	for _, s := range slabs {
		_ = syscall.Munmap(s.mem)
	}
}

func (p *Pool) currentWait() <-chan struct{} {
	p.notifyMu.Lock()
	ch := p.waitCh
	p.notifyMu.Unlock()
	return ch
}

func (p *Pool) notify() {
	if p.waiters.Load() == 0 {
		return
	}
	p.notifyMu.Lock()
	close(p.waitCh)
	p.waitCh = make(chan struct{})
	p.notifyMu.Unlock()
}

func (p *Pool) pinGeneration() *generation {
	for {
		gen := p.active.Load()
		if gen == nil {
			return nil
		}
		gen.refs.Add(1)
		if p.active.Load() == gen {
			return gen
		}
		gen.refs.Add(-1)
	}
}

func (p *Pool) pruneGenerations() {
	p.gensMu.Lock()
	p.pruneGenerationsLocked()
	p.gensMu.Unlock()
}

func (p *Pool) pruneGenerationsLocked() {
	active := p.active.Load()
	kept := p.gens[:0]
	for _, gen := range p.gens {
		if gen == active || gen.refs.Load() > 0 || gen.live() != 0 {
			kept = append(kept, gen)
		}
	}
	p.gens = kept
}

func (p *Pool) addPartialLocked(shard *classShard, s *slab) {
	if s.inList {
		return
	}
	s.prev = nil
	s.next = shard.partial
	if s.next != nil {
		s.next.prev = s
	}
	shard.partial = s
	s.inList = true
}

func (p *Pool) removePartialLocked(shard *classShard, s *slab) {
	if !s.inList {
		return
	}
	if s.prev != nil {
		s.prev.next = s.next
	} else {
		shard.partial = s.next
	}
	if s.next != nil {
		s.next.prev = s.prev
	}
	s.prev = nil
	s.next = nil
	s.inList = false
}
