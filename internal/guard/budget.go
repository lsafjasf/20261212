package guard

import (
	"context"
	"sync"
	"time"
)

// budget is one token bucket shared by every background scan. Callers reserve
// bytes before issuing reads, so concurrent bulk queries cannot multiply the
// configured background I/O rate.
type budget struct {
	mu       sync.Mutex
	rate     float64
	capacity float64
	tokens   float64
	last     time.Time
	now      func() time.Time
	after    func(time.Duration) <-chan time.Time
	stats    *counters
}

func newBudget(rate, burst int64, stats *counters) *budget {
	b := &budget{
		rate:     float64(rate),
		capacity: float64(burst),
		tokens:   float64(burst),
		now:      time.Now,
		after:    time.After,
		stats:    stats,
	}
	b.last = b.now()
	return b
}

func (b *budget) acquire(ctx context.Context, bytes int64) error {
	if bytes <= 0 {
		return nil
	}
	need := float64(bytes)
	var throttled bool
	for {
		b.mu.Lock()
		now := b.now()
		if now.After(b.last) {
			b.tokens = min(b.capacity, b.tokens+now.Sub(b.last).Seconds()*b.rate)
			b.last = now
		}
		if b.tokens >= need {
			b.tokens -= need
			b.mu.Unlock()
			return nil
		}
		wait := time.Duration((need - b.tokens) / b.rate * float64(time.Second))
		if wait < time.Microsecond {
			wait = time.Microsecond
		}
		b.mu.Unlock()

		if !throttled {
			throttled = true
			b.stats.budgetThrottles.Add(1)
		}
		started := b.now()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-b.after(wait):
			b.stats.budgetWaitNanos.Add(uint64(time.Since(started)))
		}
	}
}
