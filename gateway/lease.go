package gateway

import (
	"sync/atomic"
	"time"
)

// Lease owns one handshake's scratch buffer reservation.
type Lease struct {
	controller *Controller
	tier       Tier
	reserved   int64
	startedAt  time.Time
	released   atomic.Bool
}

// Tier returns the admission class that owns this lease.
func (l *Lease) Tier() Tier { return l.tier }

// StartedAt is when admission granted the handshake slot.
func (l *Lease) StartedAt() time.Time { return l.startedAt }

// Release returns the handshake buffer and records whether the attempt
// succeeded. Releasing an admitted lease never affects established sessions.
func (l *Lease) Release(observed time.Duration, success bool) {
	if l == nil || l.controller == nil || !l.released.CompareAndSwap(false, true) {
		return
	}
	l.controller.releaseLease(l, observed, success)
}
