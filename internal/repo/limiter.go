package repo

import (
	"context"
	"errors"
	"sync"
)

var ErrTempBudgetExceeded = errors.New("temporary space budget exceeded")

type SpaceLimiter struct {
	mu      sync.Mutex
	limit   int64
	used    int64
	peak    int64
	waiters []chan struct{}
}

func NewSpaceLimiter(limit int64) *SpaceLimiter {
	if limit < 0 {
		limit = 0
	}
	return &SpaceLimiter{limit: limit}
}

func (l *SpaceLimiter) Reserve(ctx context.Context, n int64) error {
	if n < 0 {
		return ErrTempBudgetExceeded
	}
	for {
		l.mu.Lock()
		if n <= l.limit-l.used {
			l.used += n
			if l.used > l.peak {
				l.peak = l.used
			}
			l.mu.Unlock()
			return nil
		}
		if n > l.limit {
			l.mu.Unlock()
			return ErrTempBudgetExceeded
		}
		notify := make(chan struct{})
		l.waiters = append(l.waiters, notify)
		l.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-notify:
		}
	}
}

func (l *SpaceLimiter) Release(n int64) {
	if n <= 0 {
		return
	}
	l.mu.Lock()
	l.used -= n
	if l.used < 0 {
		l.used = 0
	}
	waiters := l.waiters
	l.waiters = nil
	l.mu.Unlock()
	for _, notify := range waiters {
		close(notify)
	}
}

func (l *SpaceLimiter) Limit() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.limit
}

func (l *SpaceLimiter) Used() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.used
}

func (l *SpaceLimiter) Peak() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.peak
}
