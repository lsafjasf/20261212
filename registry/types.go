package registry

import "sync/atomic"

// ResourceState is the lifecycle state of a pooled buffer.
type ResourceState int32

const (
	StateIdle ResourceState = iota
	StateLeased
	StateHandover
	StateReleased
)

func (s ResourceState) String() string {
	switch s {
	case StateIdle:
		return "idle"
	case StateLeased:
		return "leased"
	case StateHandover:
		return "handover"
	case StateReleased:
		return "released"
	}
	return "unknown"
}

// GroupClass distinguishes healthy (foreground) tenants from background groups.
type GroupClass int

const (
	Foreground GroupClass = iota
	Background
)

// GroupState is the lifecycle state of a task group.
type GroupState int32

const (
	GroupRunning GroupState = iota
	GroupPaused
	GroupTerminating
	GroupDone
)

// Resource is a pooled buffer tracked by the registry.
type Resource struct {
	id         int
	state      atomic.Int32
	owner      atomic.Int64
	ownerCls   atomic.Int32
	handles    atomic.Int32
	generation atomic.Uint64
	ackCh      chan struct{}
	ackOnce    atomic.Bool
}

func newResource(id int) *Resource {
	res := &Resource{id: id, ackCh: make(chan struct{}, 1)}
	res.state.Store(int32(StateIdle))
	res.owner.Store(-1)
	return res
}

// ID returns the registry-local resource identifier.
func (res *Resource) ID() int { return res.id }

// State returns the current lifecycle state.
func (res *Resource) State() ResourceState { return ResourceState(res.state.Load()) }

// OpenHandles reports how many buffers are currently open against the resource.
func (res *Resource) OpenHandles() int { return int(res.handles.Load()) }

// OwnerClass returns the class of the group currently leasing the resource.
func (res *Resource) OwnerClass() GroupClass { return GroupClass(res.ownerCls.Load()) }
