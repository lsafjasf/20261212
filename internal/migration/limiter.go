package migration

import (
	"context"
	"sync"
	"time"
)

type byteLimiter struct {
	mu     sync.Mutex
	rate   float64
	tokens float64
	last   time.Time
}

func newByteLimiter(rate float64) *byteLimiter {
	if rate <= 0 {
		return nil
	}
	return &byteLimiter{rate: rate}
}

func (l *byteLimiter) wait(ctx context.Context, bytes int64) error {
	if l == nil || bytes <= 0 {
		return nil
	}
	remaining := float64(bytes)
	for remaining > 0 {
		now := time.Now()
		l.mu.Lock()
		if l.last.IsZero() {
			l.last = now
		}
		elapsed := now.Sub(l.last).Seconds()
		l.tokens += elapsed * l.rate
		burst := l.rate / 10
		if l.tokens > burst {
			l.tokens = burst
		}
		l.last = now

		consumed := remaining
		if consumed > l.tokens {
			consumed = l.tokens
		}
		l.tokens -= consumed
		remaining -= consumed
		waitSeconds := 0.0
		if remaining > 0 {
			waitSeconds = remaining / l.rate
		}
		l.mu.Unlock()

		if waitSeconds > 0 {
			timer := time.NewTimer(time.Duration(waitSeconds * float64(time.Second)))
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return nil
}
