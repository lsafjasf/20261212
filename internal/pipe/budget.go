package pipe

import "sync/atomic"

// Budget is the global in-memory buffering allowance shared by all sinks.
// Capacity is expressed in slots; one slot holds one result of up to
// MaxPayload bytes, so peak buffer memory is bounded by
// slots * MaxPayload regardless of how receivers behave.
type Budget struct {
	slots    int64
	inUse    atomic.Int64
	peak     atomic.Int64
	MaxBytes int64 // hard memory cap, derived: slots * MaxPayload
}

// MaxPayload is the largest accepted result payload (8 KiB).
const MaxPayload = 8 << 10

// NewBudget creates a budget whose total buffering never exceeds maxBytes.
func NewBudget(maxBytes int64) *Budget {
	slots := maxBytes / MaxPayload
	return &Budget{slots: slots, MaxBytes: slots * MaxPayload}
}

// TotalSlots returns the global slot pool size.
func (b *Budget) TotalSlots() int64 { return b.slots }

// Acquire takes n slots, reporting false if they are not available.
func (b *Budget) Acquire(n int64) bool {
	for {
		cur := b.inUse.Load()
		if cur+n > b.slots {
			return false
		}
		if b.inUse.CompareAndSwap(cur, cur+n) {
			for {
				p := b.peak.Load()
				if cur+n <= p || b.peak.CompareAndSwap(p, cur+n) {
					break
				}
			}
			return true
		}
	}
}

// Release returns n slots to the pool.
func (b *Budget) Release(n int64) { b.inUse.Add(-n) }

// InUse returns the currently held slots.
func (b *Budget) InUse() int64 { return b.inUse.Load() }

// PeakBytes returns the high-water mark of buffer memory in bytes.
func (b *Budget) PeakBytes() int64 { return b.peak.Load() * MaxPayload }
