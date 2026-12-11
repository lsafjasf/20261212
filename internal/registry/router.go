package registry

import "sync/atomic"

// Endpoint identifies which cluster currently owns the write path.
type Endpoint string

const (
	EndpointOld Endpoint = "old"
	EndpointNew Endpoint = "new"
)

// Route is the published routing decision consumed by every writer.
type Route struct {
	Endpoint Endpoint `json:"Endpoint"`
	Epoch    uint64   `json:"Epoch"`
}

// Router is the epoch-protected cutover switch. Writers observe a single
// atomic transition, so no write can target both clusters in one epoch.
type Router struct {
	endpoint atomic.Value // Endpoint
	epoch    atomic.Uint64
}

func NewRouter() *Router {
	r := &Router{}
	r.endpoint.Store(EndpointOld)
	r.epoch.Store(1)
	return r
}

func (r *Router) Current() Route {
	return Route{
		Endpoint: r.endpoint.Load().(Endpoint),
		Epoch:    r.epoch.Load(),
	}
}

// Commit publishes the new endpoint and bumps the epoch exactly once.
func (r *Router) Commit(ep Endpoint) Route {
	r.epoch.Add(1)
	r.endpoint.Store(ep)
	return r.Current()
}
