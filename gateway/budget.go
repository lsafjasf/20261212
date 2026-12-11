package gateway

import "sync/atomic"

// memoryBudget is a lock-free accounting primitive. The controller performs
// the admission decision under its mutex, so reservations are deterministic
// even though accounting itself uses CAS for cheap metric reads.
type memoryBudget struct {
	capacity int64
	inUse    atomic.Int64
	peak     atomic.Int64
}

func newMemoryBudget(capacity int64) *memoryBudget {
	return &memoryBudget{capacity: capacity}
}

func (b *memoryBudget) tryReserve(n int64) bool {
	if n < 0 {
		return false
	}
	for {
		current := b.inUse.Load()
		next := current + n
		if next > b.capacity {
			return false
		}
		if b.inUse.CompareAndSwap(current, next) {
			for {
				peak := b.peak.Load()
				if next <= peak || b.peak.CompareAndSwap(peak, next) {
					break
				}
			}
			return true
		}
	}
}

func (b *memoryBudget) release(n int64) {
	if n > 0 {
		b.inUse.Add(-n)
	}
}

func (b *memoryBudget) bytes() int64 {
	return b.inUse.Load()
}

func (b *memoryBudget) peakBytes() int64 {
	return b.peak.Load()
}
