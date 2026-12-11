package registry

import (
	"sync"
	"sync/atomic"
)

// Registry tracks pooled buffers and coordinates exactly-once, confirmed
// resource handover between task groups.
type Registry struct {
	mu   sync.Mutex
	cond *sync.Cond
	rule atomic.Value
	res  map[int]*Resource
	next int

	// Metrics holds the invariant counters and latency samples.
	Metrics *Metrics
}

// ruleHolder keeps atomic.Value's concrete type stable across rule swaps.
type ruleHolder struct{ rule ReleaseRule }

// NewRegistry creates a registry that starts with the given release rule.
func NewRegistry(rule ReleaseRule) *Registry {
	if rule == nil {
		rule = ImmediateRule{}
	}
	r := &Registry{res: make(map[int]*Resource), Metrics: &Metrics{}}
	r.cond = sync.NewCond(&r.mu)
	r.rule.Store(ruleHolder{rule})
	return r
}

// SwapRule atomically replaces the release-confirmation rule at runtime.
// In-flight handovers finish under the rule they loaded at start.
func (r *Registry) SwapRule(rule ReleaseRule) {
	if rule == nil {
		rule = ImmediateRule{}
	}
	r.rule.Store(ruleHolder{rule})
}

// Rule returns the currently active release rule.
func (r *Registry) Rule() ReleaseRule { return r.rule.Load().(ruleHolder).rule }

// AddResource adds a new idle buffer to the pool and returns its ID.
func (r *Registry) AddResource() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	id := r.next
	r.next++
	r.res[id] = newResource(id)
	return id
}

// Get returns the resource with the given ID.
func (r *Registry) Get(id int) *Resource {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.res[id]
}

// Lease acquires an idle buffer for the group, or returns nil if none is free.
func (r *Registry) Lease(groupID int64, cls GroupClass) *Resource {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, res := range r.res {
		if res.state.CompareAndSwap(int32(StateIdle), int32(StateLeased)) {
			res.generation.Add(1)
			res.owner.Store(groupID)
			res.ownerCls.Store(int32(cls))
			// Drop any stale ack from a previous generation.
			select {
			case <-res.ackCh:
			default:
			}
			res.ackOnce.Store(false)
			return res
		}
	}
	return nil
}

// OpenHandle opens a buffer against a leased resource. An open buffer blocks
// reclamation until it is closed.
func (r *Registry) OpenHandle(res *Resource) bool {
	if res.State() != StateLeased {
		return false
	}
	res.handles.Add(1)
	if res.State() != StateLeased {
		// Lost a race with handover begin; roll the handle back.
		if res.handles.Add(-1) == 0 {
			r.cond.Broadcast()
		}
		return false
	}
	return true
}

// CloseHandle closes a previously opened buffer.
func (r *Registry) CloseHandle(res *Resource) {
	if res.handles.Add(-1) == 0 {
		r.mu.Lock()
		r.cond.Broadcast()
		r.mu.Unlock()
	}
}

// Ack acknowledges a pending handover for rules that require confirmation
// from the successor group.
func (r *Registry) Ack(res *Resource) {
	if res.ackOnce.CompareAndSwap(false, true) {
		select {
		case res.ackCh <- struct{}{}:
		default:
		}
	}
}
