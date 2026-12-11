package wal

import (
	"context"
	"sync"
	"time"
)

// RateLimiter is a token bucket measured in bytes per second. It caps burst
// credit at one second of rate so a migration cannot consume a large burst
// after being idle.
type RateLimiter struct {
	mu     sync.Mutex
	rate   int64
	tokens float64
	last   time.Time
}

// NewRateLimiter creates a limiter. A non-positive rate means unlimited.
func NewRateLimiter(rateBytesPerSecond int64) *RateLimiter {
	return &RateLimiter{rate: rateBytesPerSecond, last: time.Now()}
}

// Wait blocks until n bytes are available or ctx is canceled.
func (l *RateLimiter) Wait(ctx context.Context, n int) error {
	if l == nil || l.rate <= 0 || n <= 0 {
		return nil
	}
	for {
		l.mu.Lock()
		now := time.Now()
		elapsed := now.Sub(l.last).Seconds()
		l.last = now
		l.tokens += elapsed * float64(l.rate)
		if burst := float64(l.rate); l.tokens > burst {
			l.tokens = burst
		}
		if l.tokens >= float64(n) {
			l.tokens -= float64(n)
			l.mu.Unlock()
			return nil
		}
		deficit := float64(n) - l.tokens
		wait := time.Duration(deficit / float64(l.rate) * float64(time.Second))
		if wait < time.Millisecond {
			wait = time.Millisecond
		}
		l.mu.Unlock()

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
