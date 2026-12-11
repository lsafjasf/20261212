package gate

import (
	"sort"
	"sync/atomic"
	"time"
)

// DurationWindow is a fixed-size lock-free ring used on the hot path.
// Snapshot values may be overwritten concurrently; that is acceptable for a
// rolling p99 and avoids introducing a mutex into request handling.
type DurationWindow struct {
	slots []atomic.Int64
	index atomic.Uint64
	count atomic.Uint64
}

func NewDurationWindow(size int) *DurationWindow {
	if size < 1 {
		size = 1
	}
	return &DurationWindow{slots: make([]atomic.Int64, size)}
}

func (w *DurationWindow) Observe(d time.Duration) {
	n := w.index.Add(1)
	w.slots[(n-1)%uint64(len(w.slots))].Store(int64(d))
	w.count.Add(1)
}

func (w *DurationWindow) Len() int {
	n := w.count.Load()
	if n > uint64(len(w.slots)) {
		return len(w.slots)
	}
	return int(n)
}

func (w *DurationWindow) Values() []time.Duration {
	values := make([]time.Duration, 0, len(w.slots))
	for i := range w.slots {
		if ns := w.slots[i].Load(); ns > 0 {
			values = append(values, time.Duration(ns))
		}
	}
	return values
}

func (w *DurationWindow) Percentile(p float64) time.Duration {
	values := w.Values()
	if len(values) == 0 {
		return 0
	}
	if p <= 0 {
		p = 0
	}
	if p >= 1 {
		p = 1
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	idx := int(float64(len(values)-1) * p)
	return values[idx]
}
