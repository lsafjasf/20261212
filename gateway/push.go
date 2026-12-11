package gateway

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var ErrPushClosed = errors.New("push dispatcher closed")

// Push is a server-originated message for an already established session.
type Push struct {
	SessionID string
	Payload   []byte
}

// PushConfig reserves an executor and queue independently from handshake
// admission. A saturated handshake lane therefore cannot consume push workers.
type PushConfig struct {
	Workers int
	Queue   int
	Handler func(context.Context, Push) error
}

type pushJob struct {
	ctx  context.Context
	push Push
}

type PushStats struct {
	Accepted  uint64
	Delivered uint64
	Failed    uint64
	Queued    int
}

// PushDispatcher is a bounded, session-safe server push lane.
type PushDispatcher struct {
	mu      sync.RWMutex
	jobs    chan pushJob
	handler func(context.Context, Push) error
	closed  bool
	wg      sync.WaitGroup

	accepted  atomic.Uint64
	delivered atomic.Uint64
	failed    atomic.Uint64
}

// NewPushDispatcher starts the configured workers immediately.
func NewPushDispatcher(cfg PushConfig) (*PushDispatcher, error) {
	if cfg.Workers <= 0 || cfg.Queue <= 0 {
		return nil, errors.New("push workers and queue must be positive")
	}
	if cfg.Handler == nil {
		return nil, errors.New("push handler is required")
	}
	d := &PushDispatcher{
		jobs:    make(chan pushJob, cfg.Queue),
		handler: cfg.Handler,
	}
	d.wg.Add(cfg.Workers)
	for i := 0; i < cfg.Workers; i++ {
		go d.worker()
	}
	return d, nil
}

func (d *PushDispatcher) worker() {
	defer d.wg.Done()
	for job := range d.jobs {
		ctx := job.ctx
		if ctx == nil {
			ctx = context.Background()
		}
		if err := d.handler(ctx, job.push); err != nil {
			d.failed.Add(1)
			continue
		}
		d.delivered.Add(1)
	}
}

// Submit enqueues a push without consulting handshake quotas. Backpressure is
// expressed only through this lane's own bounded queue and caller context.
func (d *PushDispatcher) Submit(ctx context.Context, push Push) error {
	if ctx == nil {
		ctx = context.Background()
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return ErrPushClosed
	}
	select {
	case d.jobs <- pushJob{ctx: ctx, push: push}:
		d.accepted.Add(1)
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Stats returns counters plus the current queue depth.
func (d *PushDispatcher) Stats() PushStats {
	return PushStats{
		Accepted:  d.accepted.Load(),
		Delivered: d.delivered.Load(),
		Failed:    d.failed.Load(),
		Queued:    len(d.jobs),
	}
}

// Close stops accepting work and waits for the reserved workers to drain.
func (d *PushDispatcher) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	d.mu.Lock()
	if !d.closed {
		d.closed = true
		close(d.jobs)
	}
	d.mu.Unlock()

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		select {
		case <-done:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// WaitDelivered blocks until at least n pushes have completed or ctx expires.
func (d *PushDispatcher) WaitDelivered(ctx context.Context, n uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		if d.delivered.Load() >= n {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
