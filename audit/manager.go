package audit

import (
	"sync"
	"sync/atomic"
	"time"
)

// drainTimeout bounds how long a Switch waits for in-flight requests to
// finish before returning. Visibility of the new version is immediate
// regardless of this value; only memory reclamation of the old snapshot is
// deferred to a background reaper when the bound is exceeded.
const drainTimeout = 500 * time.Millisecond

// refSnapshot pairs an immutable Snapshot with a live reference count.
// refSnapshot objects are never reused after retirement, which keeps the
// acquire/reload protocol free of ABA hazards.
type refSnapshot struct {
	snap    *Snapshot
	refs    atomic.Int64
	retired atomic.Bool
	closed  atomic.Bool
	done    chan struct{} // closed exactly once when refs reaches 0 after retirement
}

func newRefSnapshot(snap *Snapshot) *refSnapshot {
	rs := &refSnapshot{snap: snap, done: make(chan struct{})}
	rs.refs.Store(1) // the manager itself holds one reference while active
	return rs
}

// release drops one reference. When the last active scope releases a retired
// snapshot, its done channel is closed so the reaper can free it.
func (rs *refSnapshot) release() {
	n := rs.refs.Add(-1)
	// An active snapshot can transiently hit zero while an Acquire retry is
	// in flight; only a *retired* snapshot with zero live scopes is truly
	// drained. CompareAndSwap guards the close so it happens exactly once.
	if n == 0 && rs.retired.Load() && rs.closed.CompareAndSwap(false, true) {
		close(rs.done)
	}
}

// Manager owns the currently published policy version and serializes
// switches. It is safe for concurrent use.
type Manager struct {
	current atomic.Pointer[refSnapshot]

	switchMu     sync.Mutex
	retired      []*refSnapshot
	lastSwitchNS atomic.Int64

	metrics *Metrics

	stopOnce               sync.Once
	stopReaper, reaperDone chan struct{}
}

const reapInterval = 50 * time.Millisecond

func NewManager() *Manager {
	m := &Manager{metrics: new(Metrics)}
	m.stopReaper = make(chan struct{})
	m.reaperDone = make(chan struct{})
	go m.backgroundReap(reapInterval, m.stopReaper, m.reaperDone)
	return m
}

// Close stops the background reaper. Retired snapshots still referenced by
// in-flight requests are released naturally when those scopes end.
func (m *Manager) Close() {
	m.stopOnce.Do(func() {
		close(m.stopReaper)
		<-m.reaperDone
	})
}

// Metrics returns a point-in-time snapshot of engine counters.
func (m *Manager) Metrics() MetricsSnapshot { return m.metrics.snapshot() }

// LastSwitchLatency reports how long the most recent Switch call took,
// including its bounded in-flight drain.
func (m *Manager) LastSwitchLatency() time.Duration {
	return time.Duration(m.lastSwitchNS.Load())
}

// ActiveVersion returns the version every newly acquired scope will use,
// or 0 when no policy has been published yet.
func (m *Manager) ActiveVersion() int64 {
	rs := m.current.Load()
	if rs == nil {
		return 0
	}
	return rs.snap.Version()
}

// Publish installs the first policy. Subsequent replacements must go
// through Switch so versions stay monotonic.
func (m *Manager) Publish(snap *Snapshot) error {
	if snap == nil {
		return ErrEmptyPolicy
	}
	m.switchMu.Lock()
	defer m.switchMu.Unlock()
	if m.current.Load() != nil {
		return m.replaceLocked(snap)
	}
	m.current.Store(newRefSnapshot(snap))
	return nil
}

// Switch atomically replaces the active policy. Every request that acquired
// its scope before the swap keeps auditing under the old version; every
// request acquiring afterwards uses the new one. The same request can
// therefore never observe two versions.
func (m *Manager) Switch(snap *Snapshot) error {
	if snap == nil {
		return ErrEmptyPolicy
	}
	start := time.Now()
	m.switchMu.Lock()
	err := m.replaceLocked(snap)
	m.switchMu.Unlock()
	if err != nil {
		return err
	}
	m.lastSwitchNS.Store(time.Since(start).Nanoseconds())
	return nil
}

// replaceLocked performs the atomic swap and retires the previous snapshot.
// Caller must hold switchMu.
func (m *Manager) replaceLocked(snap *Snapshot) error {
	old := m.current.Load()
	if old != nil && snap.Version() <= old.snap.Version() {
		return ErrBadVersion
	}
	fresh := newRefSnapshot(snap)
	m.current.Store(fresh) // single atomic publish; lock-free readers

	if old != nil {
		old.retired.Store(true)
		old.release() // drop the manager's own reference
		m.retired = append(m.retired, old)
		m.reapLocked()
	}
	return nil
}

// reapLocked waits (bounded) for retired snapshots to drain, then drops them.
// Snapshots still busy when the bound expires stay in the list and are
// reclaimed by backgroundReap without blocking future switches.
func (m *Manager) reapLocked() {
	deadline := time.Now().Add(drainTimeout)
	kept := m.retired[:0]
	for _, rs := range m.retired {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			kept = append(kept, rs)
			continue
		}
		select {
		case <-rs.done:
			// fully drained: nothing else references it, drop on return
		case <-time.After(remaining):
			kept = append(kept, rs)
		}
	}
	m.retired = kept
}

// backgroundReap frees retired snapshots whose in-flight requests outlasted
// the bounded drain inside Switch, so reclamation never blocks a switch.
func (m *Manager) backgroundReap(interval time.Duration, stop, done chan struct{}) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	defer close(done)
	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
		m.switchMu.Lock()
		kept := m.retired[:0]
		for _, rs := range m.retired {
			select {
			case <-rs.done:
			default:
				kept = append(kept, rs)
			}
		}
		m.retired = kept
		m.switchMu.Unlock()
	}
}

// acquire pins the caller to one immutable Snapshot for the lifetime of the
// returned Scope. The double-check after bumping the refcount closes the
// window where the pointer can change between load and increment.
func (m *Manager) acquire() (*refSnapshot, error) {
	for {
		rs := m.current.Load()
		if rs == nil {
			m.metrics.addErrors(1)
			return nil, ErrNoPolicy
		}
		rs.refs.Add(1)
		if m.current.Load() == rs {
			return rs, nil
		}
		rs.release() // swapped out between load and increment; retry
	}
}
