package registry

import (
	"context"
	"sync"
	"sync/atomic"
)

// Group is a task group leasing buffers from the registry. Terminating and
// paused groups each complete their resource handover independently.
type Group struct {
	ID    int64
	Class GroupClass
	reg   *Registry
	state atomic.Int32
	mu    sync.Mutex
	owned []*Resource
	done  chan struct{}
}

// NewGroup registers a running task group.
func (r *Registry) NewGroup(id int64, cls GroupClass) *Group {
	g := &Group{ID: id, Class: cls, reg: r, done: make(chan struct{})}
	g.state.Store(int32(GroupRunning))
	return g
}

// State returns the group's lifecycle state.
func (g *Group) State() GroupState { return GroupState(g.state.Load()) }

// Done closes when the group's handover has fully completed.
func (g *Group) Done() <-chan struct{} { return g.done }

// Lease acquires a buffer for the group.
func (g *Group) Lease() *Resource {
	if g.State() != GroupRunning {
		return nil
	}
	res := g.reg.Lease(g.ID, g.Class)
	if res == nil {
		return nil
	}
	g.mu.Lock()
	if g.State() == GroupRunning {
		g.owned = append(g.owned, res)
		g.mu.Unlock()
		return res
	}
	g.mu.Unlock()
	// The group began terminating concurrently; hand the buffer straight over.
	_ = g.reg.Handover(context.Background(), res)
	return nil
}

// Terminate marks the group terminating and hands over all its buffers.
func (g *Group) Terminate(ctx context.Context) error {
	if !g.state.CompareAndSwap(int32(GroupRunning), int32(GroupTerminating)) {
		<-g.done
		return nil
	}
	err := g.handoverAll(ctx)
	g.state.Store(int32(GroupDone))
	close(g.done)
	return err
}

// Pause marks the group paused and hands over all its buffers, so a
// successor can pick them up while the group is suspended.
func (g *Group) Pause(ctx context.Context) error {
	if !g.state.CompareAndSwap(int32(GroupRunning), int32(GroupPaused)) {
		<-g.done
		return nil
	}
	err := g.handoverAll(ctx)
	g.state.Store(int32(GroupDone))
	close(g.done)
	return err
}

func (g *Group) handoverAll(ctx context.Context) error {
	g.mu.Lock()
	owned := g.owned
	g.owned = nil
	g.mu.Unlock()
	var first error
	for _, res := range owned {
		if err := g.reg.Handover(ctx, res); err != nil && first == nil {
			first = err
		}
	}
	return first
}
