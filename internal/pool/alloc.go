package pool

import (
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"syscall"
	"time"
)

// Allocate returns a stable object from the active generation. maxWait bounds
// admission time; values above eight seconds are clamped so large-object work
// can never be deferred indefinitely.
func (p *Pool) Allocate(size int, maxWait time.Duration) (*Allocation, error) {
	if size <= 0 || size > MaxObjectSize {
		return nil, ErrInvalidSize
	}
	if maxWait < 0 {
		maxWait = 0
	}
	if maxWait > DefaultWait {
		maxWait = DefaultWait
	}

	classIndex := classFor(size)
	start := time.Now()
	var deadline time.Time
	if maxWait > 0 {
		deadline = start.Add(maxWait)
	}
	var wait <-chan struct{}

	for {
		if p.closed.Load() {
			if wait != nil {
				p.waiters.Add(-1)
			}
			return nil, ErrClosed
		}
		gen := p.pinGeneration()
		if gen == nil {
			if wait != nil {
				p.waiters.Add(-1)
			}
			return nil, ErrClosed
		}

		zone := ZoneSmall
		if size > gen.threshold {
			zone = ZoneLarge
		}
		if p.reserveQuota(gen, zone, size) {
			shardIndex := int(p.shardSeq[classIndex].Add(1)-1) % shardCount
			if s, offset, ok := p.takeSlot(classIndex, shardIndex); ok {
				p.liveBlocks.Add(1)
				p.liveBytes.Add(int64(size))
				p.allocations.Add(1)
				id := p.nextAllocation.Add(1)
				data := s.mem[offset+HeaderSize : offset+HeaderSize+size : offset+HeaderSize+size]
				if wait != nil {
					p.waiters.Add(-1)
				}
				return &Allocation{
					Data:       data,
					id:         id,
					size:       size,
					zone:       zone,
					classIndex: classIndex,
					generation: gen.id,
					pool:       p,
					slab:       s,
					offset:     offset,
					shard:      shardIndex,
					gen:        gen,
				}, nil
			}
			p.releaseQuota(gen, zone, size)
		}
		gen.refs.Add(-1)

		now := time.Now()
		if maxWait == 0 || !now.Before(deadline) {
			if wait != nil {
				p.waiters.Add(-1)
			}
			p.failures.Add(1)
			return nil, fmt.Errorf("%w: zone=%s waited=%s", ErrCapacity, zone, time.Since(start).Round(time.Microsecond))
		}
		if wait == nil {
			p.waiters.Add(1)
			p.allocationWaits.Add(1)
			wait = p.currentWait()
			continue
		}

		timer := time.NewTimer(deadline.Sub(now))
		select {
		case <-wait:
			if !timer.Stop() {
				<-timer.C
			}
		case <-timer.C:
		}
		p.waiters.Add(-1)
		wait = nil
	}
}

func (p *Pool) release(a *Allocation) error {
	if p.closed.Load() {
		return ErrClosed
	}
	if a.slab == nil || a.gen == nil || a.size <= 0 {
		return ErrReleased
	}

	s := a.slab
	shard := &p.shards[a.classIndex][a.shard]
	shard.mu.Lock()
	oldFree := s.free
	binary.LittleEndian.PutUint32(s.mem[a.offset:a.offset+4], uint32(s.freeHead))
	s.freeHead = a.offset
	s.free++
	s.live--
	if s.live == 0 {
		p.removePartialLocked(shard, s)
		p.unmapSlab(s)
	} else if oldFree == 0 {
		p.addPartialLocked(shard, s)
	}
	shard.mu.Unlock()

	gen := a.gen
	p.releaseQuota(gen, a.zone, a.size)
	gen.refs.Add(-1)
	p.liveBlocks.Add(^uint64(0))
	p.liveBytes.Add(-int64(a.size))
	p.releases.Add(1)
	if gen != p.active.Load() && gen.live() == 0 {
		p.pruneGenerations()
	}

	a.Data = nil
	a.slab = nil
	a.gen = nil
	p.notify()
	return nil
}

func (p *Pool) reserveQuota(gen *generation, zone Zone, size int) bool {
	if zone == ZoneLarge {
		return reserveCounter(&gen.largeLive, gen.largeCap, int64(size))
	}
	return reserveCounter(&gen.smallLive, gen.smallCap, int64(size))
}

func (p *Pool) releaseQuota(gen *generation, zone Zone, size int) {
	if zone == ZoneLarge {
		gen.largeLive.Add(-int64(size))
	} else {
		gen.smallLive.Add(-int64(size))
	}
}

func reserveCounter(counter *atomic.Int64, capacity, size int64) bool {
	for {
		current := counter.Load()
		if current+size > capacity {
			return false
		}
		if counter.CompareAndSwap(current, current+size) {
			return true
		}
	}
}

func (p *Pool) takeSlot(class, shardIndex int) (*slab, int, bool) {
	if s, offset, ok := p.takeExistingSlot(class, shardIndex); ok {
		return s, offset, true
	}

	shard := &p.shards[class][shardIndex]
	shard.mu.Lock()
	if shard.partial == nil {
		s, err := p.mapSlab(class)
		if err == nil {
			p.addPartialLocked(shard, s)
		} else {
			shard.mu.Unlock()
			for offset := 1; offset < shardCount; offset++ {
				fallback := (shardIndex + offset) % shardCount
				if s, slot, ok := p.takeExistingSlot(class, fallback); ok {
					return s, slot, true
				}
			}
			return nil, 0, false
		}
	}
	s, offset, ok := p.popSlotLocked(shard)
	shard.mu.Unlock()
	return s, offset, ok
}

func (p *Pool) takeExistingSlot(class, shardIndex int) (*slab, int, bool) {
	shard := &p.shards[class][shardIndex]
	shard.mu.Lock()
	defer shard.mu.Unlock()
	for shard.partial != nil && shard.partial.free == 0 {
		p.removePartialLocked(shard, shard.partial)
	}
	if shard.partial == nil {
		return nil, 0, false
	}
	return p.popSlotLocked(shard)
}

func (p *Pool) popSlotLocked(shard *classShard) (*slab, int, bool) {
	s := shard.partial
	if s == nil {
		return nil, 0, false
	}
	offset := s.freeHead
	if offset < 0 {
		return nil, 0, false
	}
	s.freeHead = int(binary.LittleEndian.Uint32(s.mem[offset : offset+4]))
	s.free--
	s.live++
	if s.free == 0 {
		p.removePartialLocked(shard, s)
	}
	return s, offset, true
}

func (p *Pool) mapSlab(class int) (*slab, error) {
	stride := strideFor(class)
	mapSize, slots := slabSizeFor(class, stride)
	if !p.reserveMapped(int64(mapSize)) {
		return nil, ErrCapacity
	}
	mem, err := mapSlabMemory(mapSize)
	if err != nil {
		p.mapped.Add(-int64(mapSize))
		return nil, err
	}
	if p.closed.Load() {
		p.mapped.Add(-int64(mapSize))
		_ = syscall.Munmap(mem)
		return nil, ErrClosed
	}

	id := p.nextSlab.Add(1)
	if id == 0 {
		id = p.nextSlab.Add(1)
	}
	s := &slab{
		id:      id,
		class:   class,
		stride:  stride,
		mapSize: int64(mapSize),
		mem:     mem,
		free:    slots,
	}
	for slot := 0; slot < slots; slot++ {
		offset := slot * stride
		next := (slot + 1) * stride
		if slot == slots-1 {
			next = -1
		}
		binary.LittleEndian.PutUint32(mem[offset:offset+4], uint32(next))
	}
	s.freeHead = 0

	p.mapMu.Lock()
	p.slabs[s] = struct{}{}
	p.mapMu.Unlock()
	for {
		previous := p.peakMapped.Load()
		current := p.mapped.Load()
		if current <= previous || p.peakMapped.CompareAndSwap(previous, current) {
			break
		}
	}
	return s, nil
}

func (p *Pool) reserveMapped(size int64) bool {
	for {
		current := p.mapped.Load()
		if current+size > p.committed.Load() {
			return false
		}
		if p.mapped.CompareAndSwap(current, current+size) {
			return true
		}
	}
}

func (p *Pool) unmapSlab(s *slab) {
	p.mapMu.Lock()
	delete(p.slabs, s)
	p.mapMu.Unlock()
	_ = syscall.Munmap(s.mem)
	p.mapped.Add(-s.mapSize)
	s.mem = nil
}
