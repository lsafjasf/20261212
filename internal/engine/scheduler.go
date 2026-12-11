package engine

import "context"

// Scheduler keeps online small reads on a dedicated lane so background scans
// can never consume all in-flight capacity. Each lane has its own permits;
// small reads are never queued behind scan traffic.
type Scheduler struct {
	online chan struct{}
	scan   chan struct{}
}

// NewScheduler builds a two-lane scheduler from per-lane concurrency limits.
func NewScheduler(onlinePermits, scanPermits int) *Scheduler {
	if onlinePermits <= 0 {
		onlinePermits = 8
	}
	if scanPermits <= 0 {
		scanPermits = 4
	}
	return &Scheduler{
		online: make(chan struct{}, onlinePermits),
		scan:   make(chan struct{}, scanPermits),
	}
}

// AcquireOnline reserves an online small-read slot.
func (s *Scheduler) AcquireOnline(ctx context.Context) (release func(), err error) {
	return s.acquire(ctx, s.online)
}

// AcquireScan reserves a background scan slot.
func (s *Scheduler) AcquireScan(ctx context.Context) (release func(), err error) {
	return s.acquire(ctx, s.scan)
}

func (s *Scheduler) acquire(ctx context.Context, lane chan struct{}) (func(), error) {
	select {
	case lane <- struct{}{}:
		return func() { <-lane }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}
