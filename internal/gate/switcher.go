package gate

import (
	"sync"
	"sync/atomic"
)

// Snapshot binds a complete Version to a monotonically increasing generation.
// The pointer is replaced atomically, never mutated in place.
type Snapshot struct {
	Version    *Version
	Generation uint64
}

// Switcher is the only source of version selection for production requests.
// Handlers load the current snapshot once and keep the local pointer until done.
type Switcher struct {
	current atomic.Pointer[Snapshot]
	mu      sync.Mutex
	nextGen uint64
}

func NewSwitcher(initial *Version) *Switcher {
	s := &Switcher{nextGen: 1}
	s.current.Store(&Snapshot{Version: initial, Generation: 1})
	return s
}

func (s *Switcher) Current() *Snapshot {
	return s.current.Load()
}

// Activate replaces the complete version bundle in one atomic store. Requests
// already holding an older snapshot finish on that snapshot.
func (s *Switcher) Activate(v *Version) *Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextGen++
	next := &Snapshot{Version: v, Generation: s.nextGen}
	s.current.Store(next)
	return next
}
