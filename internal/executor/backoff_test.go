package executor

import (
	"testing"
	"time"
)

func TestRetryDelayIsBounded(t *testing.T) {
	const (
		base = 100 * time.Millisecond
		max  = HardRetryDelayLimit
	)

	for attempt := 1; attempt <= 100; attempt++ {
		for _, random := range []float64{0, 0.25, 0.5, 0.99, 1} {
			delay := retryDelay(attempt, base, max, random)
			if delay < 0 {
				t.Fatalf("attempt %d produced negative delay %v", attempt, delay)
			}
			if delay > max {
				t.Fatalf("attempt %d produced %v, above %v", attempt, delay, max)
			}
		}
	}
}

func TestRetryDelayJitterWindow(t *testing.T) {
	const base = 100 * time.Millisecond

	if got := retryDelay(1, base, HardRetryDelayLimit, 0); got != base/2 {
		t.Fatalf("first attempt low jitter = %v, want %v", got, base/2)
	}
	if got := retryDelay(1, base, HardRetryDelayLimit, 1); got != base {
		t.Fatalf("first attempt high jitter = %v, want %v", got, base)
	}
	if got := retryDelay(100, base, HardRetryDelayLimit, 0); got != HardRetryDelayLimit/2 {
		t.Fatalf("capped low jitter = %v, want %v", got, HardRetryDelayLimit/2)
	}
	if got := retryDelay(100, base, HardRetryDelayLimit, 1); got != HardRetryDelayLimit {
		t.Fatalf("capped high jitter = %v, want %v", got, HardRetryDelayLimit)
	}
}
