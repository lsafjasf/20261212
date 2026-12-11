package registry

import (
	"context"
	"time"
)

// Handover runs the two-phase release protocol for one resource:
//
//  1. Leased -> Handover (exactly-once; concurrent attempts are rejected
//     idempotently so a resource is never released twice).
//  2. Wait for the active release-confirmation rule, then for all open
//     buffers to drain, then Handover -> Released and back to the idle pool.
//
// The resource is never returned to the pool while buffers are still open.
func (r *Registry) Handover(ctx context.Context, res *Resource) error {
	for {
		switch res.State() {
		case StateIdle, StateReleased:
			// Already handed over: reject the duplicate attempt.
			r.Metrics.rejectedDuplicates.Add(1)
			return nil
		case StateHandover:
			// Another goroutine is completing this handover.
			r.Metrics.rejectedDuplicates.Add(1)
			return nil
		case StateLeased:
			if res.state.CompareAndSwap(int32(StateLeased), int32(StateHandover)) {
				return r.completeHandover(ctx, res)
			}
		}
	}
}

func (r *Registry) completeHandover(ctx context.Context, res *Resource) error {
	start := time.Now()
	cls := res.OwnerClass()
	rule := r.Rule()
	if err := rule.Confirm(ctx, res, r); err != nil {
		return err
	}

	// Open buffers must not be reclaimed: wait for them to drain.
	r.mu.Lock()
	for res.handles.Load() > 0 {
		r.cond.Wait()
	}
	r.mu.Unlock()

	if !res.state.CompareAndSwap(int32(StateHandover), int32(StateReleased)) {
		// Unreachable under the state machine; counted as a hard violation.
		r.Metrics.duplicateReleases.Add(1)
		return nil
	}
	if res.handles.Load() > 0 {
		// Unreachable: released while a buffer was still open.
		r.Metrics.earlyReturns.Add(1)
	}
	res.owner.Store(-1)
	res.state.Store(int32(StateIdle))
	r.Metrics.recordHandover(time.Since(start), cls)
	r.mu.Lock()
	r.cond.Broadcast()
	r.mu.Unlock()
	return nil
}

// WaitIdle blocks until no resource is leased or in handover, or the timeout
// elapses. It reports whether the pool fully converged.
func (r *Registry) WaitIdle(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	r.mu.Lock()
	defer r.mu.Unlock()
	for {
		converged := true
		for _, res := range r.res {
			if s := res.State(); s == StateLeased || s == StateHandover {
				converged = false
				break
			}
		}
		if converged {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		r.cond.Wait()
	}
}

// AckPending acknowledges every resource currently awaiting handover
// confirmation, as a successor group would after taking the buffers over.
// It returns the number of resources acknowledged.
func (r *Registry) AckPending() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	acked := 0
	for _, res := range r.res {
		if res.State() == StateHandover {
			r.Ack(res)
			acked++
		}
	}
	return acked
}
