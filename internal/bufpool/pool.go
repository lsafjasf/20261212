// Package bufpool implements the ingress receive-buffer pool with runtime
// switchable adaptive tiers.
//
// Small-request bursts and large bulk transfers share one global memory
// budget (a weighted semaphore). Buffers are recycled through size-class free
// lists. Switching tier never restarts the server and never invalidates
// buffers already handed out: in-flight buffers stay valid and are reclaimed
// or recycled when their holder returns them.
package bufpool

import (
	"sort"
	"sync"
	"sync/atomic"
)

// Tier names selectable at runtime.
const (
	TierSmall    = "small"
	TierAdaptive = "adaptive"
	TierLarge    = "large"
)

// classDef describes one size class in a tier.
type classDef struct {
	size  int
	slots int // maximum retained buffers of this class
}

var tierClasses = map[string][]classDef{
	TierSmall: {
		{512, 1024}, {1 << 10, 1024}, {4 << 10, 512},
	},
	TierAdaptive: {
		{512, 1024}, {1 << 10, 1024}, {4 << 10, 512},
		{64 << 10, 128}, {256 << 10, 64},
	},
	TierLarge: {
		{512, 1024}, {1 << 10, 1024}, {4 << 10, 512},
		{64 << 10, 128}, {256 << 10, 96}, {1 << 20, 32},
	},
}

// classPool is one bounded free list plus its tier membership bookkeeping.
type classPool struct {
	size  int
	limit int
	free  [][]byte
}

// Pool is the shared ingress buffer pool. The zero value is not usable;
// call New.
type Pool struct {
	mu      sync.Mutex
	cond    sync.Cond
	used    int
	cap     int
	classes map[int]*classPool // keyed by size, across all tiers

	tier atomic.Pointer[tierConfig]

	gets      atomic.Uint64
	poolHits  atomic.Uint64
	allocs    atomic.Uint64
	blocked   atomic.Uint64
	reclaimed atomic.Uint64
}

type tierConfig struct {
	name    string
	enabled map[int]bool // size-class sizes enabled in this tier
}

// New creates a pool capped at capBytes and starts in the given tier.
func New(capBytes int, tier string) *Pool {
	p := &Pool{cap: capBytes, classes: make(map[int]*classPool)}
	p.cond.L = &p.mu
	for _, defs := range tierClasses {
		for _, d := range defs {
			if _, ok := p.classes[d.size]; !ok {
				p.classes[d.size] = &classPool{size: d.size, limit: d.slots}
			}
		}
	}
	if err := p.SetTier(tier); err != nil {
		panic(err)
	}
	return p
}

// SetTier switches the active tier without restarting or disturbing in-flight
// buffers. Free lists of classes absent from the new tier are drained so the
// memory budget shrinks immediately.
func (p *Pool) SetTier(tier string) error {
	defs, ok := tierClasses[tier]
	if !ok {
		return ErrUnknownTier
	}
	enabled := make(map[int]bool, len(defs))
	for _, d := range defs {
		enabled[d.size] = true
	}

	p.mu.Lock()
	for size, cp := range p.classes {
		if enabled[size] {
			continue
		}
		for _, b := range cp.free {
			p.used -= cap(b)
			p.reclaimed.Add(1)
		}
		cp.free = nil
	}
	cfg := &tierConfig{name: tier, enabled: enabled}
	p.tier.Store(cfg)
	p.cond.Broadcast()
	p.mu.Unlock()
	return nil
}

// Tier returns the active tier name.
func (p *Pool) Tier() string {
	return p.tier.Load().name
}

// classFor returns the smallest enabled class >= size, or 0 for oversize.
func (cfg *tierConfig) classFor(size int) int {
	best := 0
	for s := range cfg.enabled {
		if s >= size && (best == 0 || s < best) {
			best = s
		}
	}
	return best
}

// Get returns a buffer with len == size and cap >= size, blocking while the
// shared ingress budget is exhausted.
func (p *Pool) Get(size int) []byte {
	if size < 0 {
		panic("bufpool: negative Get size")
	}
	p.gets.Add(1)
	cfg := p.tier.Load()
	classSize := cfg.classFor(size)

	p.mu.Lock()
	if classSize > 0 {
		cp := p.classes[classSize]
		if n := len(cp.free); n > 0 {
			b := cp.free[n-1]
			cp.free = cp.free[:n-1]
			p.mu.Unlock()
			p.poolHits.Add(1)
			return b[:size]
		}
	}

	need := classSize
	if need == 0 {
		// Oversize requests cannot be pooled: reject anything beyond the
		// shared budget instead of blocking forever.
		if size > p.cap {
			p.mu.Unlock()
			panic("bufpool: request exceeds pool capacity")
		}
		need = size
	}
	waited := false
	for p.used+need > p.cap {
		waited = true
		p.cond.Wait()
	}
	if waited {
		p.blocked.Add(1)
	}
	p.used += need
	p.mu.Unlock()

	p.allocs.Add(1)
	if classSize > 0 {
		return make([]byte, size, classSize)
	}
	return make([]byte, size)
}

// Put recycles a buffer. Buffers from classes disabled by the current tier and
// oversize buffers return their budget immediately instead of being retained.
func (p *Pool) Put(buf []byte) {
	if cap(buf) == 0 {
		return
	}
	c := cap(buf)
	cfg := p.tier.Load()

	p.mu.Lock()
	defer p.mu.Unlock()

	cp, known := p.classes[c]
	if known && cfg.enabled[c] && len(cp.free) < cp.limit {
		cp.free = append(cp.free, buf[:0])
		return
	}
	p.used -= c
	p.reclaimed.Add(1)
	p.cond.Broadcast()
}

// Stats is a point-in-time snapshot of pool counters.
type Stats struct {
	Tier       string
	UsedBytes  int
	CapBytes   int
	Gets       uint64
	PoolHits   uint64
	Allocs     uint64
	Blocked    uint64
	Reclaimed  uint64
	ClassSizes []int
}

// Snapshot returns counters and the free-list state of the active tier.
func (p *Pool) Snapshot() Stats {
	cfg := p.tier.Load()
	p.mu.Lock()
	sizes := make([]int, 0, len(cfg.enabled))
	for s := range cfg.enabled {
		sizes = append(sizes, s)
	}
	st := Stats{
		Tier:      cfg.name,
		UsedBytes: p.used,
		CapBytes:  p.cap,
		Gets:      p.gets.Load(),
		PoolHits:  p.poolHits.Load(),
		Allocs:    p.allocs.Load(),
		Blocked:   p.blocked.Load(),
		Reclaimed: p.reclaimed.Load(),
	}
	p.mu.Unlock()
	sort.Ints(sizes)
	st.ClassSizes = sizes
	return st
}
