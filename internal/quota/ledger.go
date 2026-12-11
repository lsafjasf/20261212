package quota

import "sync"
import "sync/atomic"

// Window is the mutable accounting state for one logical quota window.
// A window is published through atomic.Pointer and only replaced by Ledger.Rotate.
type Window struct {
	ID             WindowID
	Base           int64
	OwnUsed        atomic.Int64
	ExternalUsed   atomic.Int64
	LentReserved   atomic.Int64
	BorrowGranted  atomic.Int64
	BorrowConsumed atomic.Int64
	Accepted       atomic.Int64
	Rejected       atomic.Int64
}

func NewWindow(id WindowID, base int64) *Window {
	w := &Window{ID: id, Base: base}
	return w
}

func (w *Window) Snapshot() WindowSnapshot {
	own := w.OwnUsed.Load()
	external := w.ExternalUsed.Load()
	lent := w.LentReserved.Load()
	borrowGranted := w.BorrowGranted.Load()
	borrowConsumed := w.BorrowConsumed.Load()
	return WindowSnapshot{
		Window:         w.ID,
		Base:           w.Base,
		OwnUsed:        own,
		ExternalUsed:   external,
		LentReserved:   lent,
		BorrowGranted:  borrowGranted,
		BorrowConsumed: borrowConsumed,
		Accepted:       w.Accepted.Load(),
		Rejected:       w.Rejected.Load(),
		Free:           w.Base - own - external - lent,
	}
}

// TryAdmitOwn consumes one request from the region's own quota. It also keeps
// quota reserved for active outgoing loans and settled incoming borrow usage.
func (w *Window) TryAdmitOwn() bool {
	for {
		own := w.OwnUsed.Load()
		external := w.ExternalUsed.Load()
		lent := w.LentReserved.Load()
		if own+external+lent >= w.Base {
			return false
		}
		if w.OwnUsed.CompareAndSwap(own, own+1) {
			w.Accepted.Add(1)
			return true
		}
	}
}

// ReserveLend atomically sets aside amount for one outgoing borrow grant.
func (w *Window) ReserveLend(amount int64) bool {
	if amount <= 0 {
		return false
	}
	for {
		own := w.OwnUsed.Load()
		external := w.ExternalUsed.Load()
		lent := w.LentReserved.Load()
		if own+external+lent+amount > w.Base {
			return false
		}
		if w.LentReserved.CompareAndSwap(lent, lent+amount) {
			return true
		}
	}
}

// SettleLent closes an outgoing loan. The full principal reservation is removed;
// consumed tokens become external usage against this lender's window quota.
func (w *Window) SettleLent(principal, consumed int64) {
	w.LentReserved.Add(-principal)
	w.ExternalUsed.Add(consumed)
}

func (w *Window) ReleaseLendReservation(amount int64) {
	w.LentReserved.Add(-amount)
}

func (w *Window) AddBorrowGrant(amount int64) {
	w.BorrowGranted.Add(amount)
}

func (w *Window) RecordBorrowAccepted() {
	w.BorrowConsumed.Add(1)
	w.Accepted.Add(1)
}

func (w *Window) RecordRejected() {
	w.Rejected.Add(1)
}

// Cumulative totals exclude the active window and are updated once at rotation.
type Cumulative struct {
	Rotations      atomic.Int64
	Accepted       atomic.Int64
	Rejected       atomic.Int64
	OwnUsed        atomic.Int64
	ExternalUsed   atomic.Int64
	LentReserved   atomic.Int64
	BorrowGranted  atomic.Int64
	BorrowConsumed atomic.Int64
}

// Ledger is the per-region, per-logical-window accounting authority.
type Ledger struct {
	region     RegionID
	base       int64
	rotateMu   sync.RWMutex
	current    atomic.Pointer[Window]
	cumulative Cumulative
}

func NewLedger(region RegionID, base int64) *Ledger {
	if base < 0 {
		base = 0
	}
	l := &Ledger{region: region, base: base}
	l.current.Store(NewWindow(0, base))
	return l
}

func (l *Ledger) Region() RegionID { return l.region }
func (l *Ledger) Base() int64      { return l.base }

func (l *Ledger) CurrentWindow() *Window { return l.current.Load() }

func (l *Ledger) Snapshot() WindowSnapshot {
	return l.current.Load().Snapshot()
}

func (l *Ledger) CumulativeSnapshot() WindowSnapshot {
	c := &l.cumulative
	return WindowSnapshot{
		Window:         -1,
		Base:           l.base,
		OwnUsed:        c.OwnUsed.Load(),
		ExternalUsed:   c.ExternalUsed.Load(),
		LentReserved:   c.LentReserved.Load(),
		BorrowGranted:  c.BorrowGranted.Load(),
		BorrowConsumed: c.BorrowConsumed.Load(),
		Accepted:       c.Accepted.Load(),
		Rejected:       c.Rejected.Load(),
	}
}

// TotalAccepted includes archived windows and the active window.
func (l *Ledger) TotalAccepted() int64 {
	return l.cumulative.Accepted.Load() + l.current.Load().Accepted.Load()
}

func (l *Ledger) TotalRejected() int64 {
	return l.cumulative.Rejected.Load() + l.current.Load().Rejected.Load()
}

func (l *Ledger) RotationCount() int64 { return l.cumulative.Rotations.Load() }

// Rotate archives the active window and installs a fresh empty window. The
// write lock waits for every admission holding the read barrier, so archived
// counters cannot miss a completed request.
func (l *Ledger) Rotate(id WindowID) (WindowSnapshot, bool, error) {
	l.rotateMu.Lock()
	defer l.rotateMu.Unlock()

	old := l.current.Load()
	if id < old.ID {
		return old.Snapshot(), false, ErrInvalidWindow
	}
	if id == old.ID {
		return old.Snapshot(), false, nil
	}

	snap := old.Snapshot()
	c := &l.cumulative
	c.Accepted.Add(snap.Accepted)
	c.Rejected.Add(snap.Rejected)
	c.OwnUsed.Add(snap.OwnUsed)
	c.ExternalUsed.Add(snap.ExternalUsed)
	c.LentReserved.Add(snap.LentReserved)
	c.BorrowGranted.Add(snap.BorrowGranted)
	c.BorrowConsumed.Add(snap.BorrowConsumed)
	c.Rotations.Add(1)

	l.current.Store(NewWindow(id, l.base))
	return snap, true, nil
}

func (l *Ledger) TryAdmitOwn() bool {
	l.rotateMu.RLock()
	defer l.rotateMu.RUnlock()
	return l.current.Load().TryAdmitOwn()
}

func (l *Ledger) ReserveLend(id WindowID, amount int64) bool {
	l.rotateMu.RLock()
	defer l.rotateMu.RUnlock()
	w := l.current.Load()
	if w.ID != id {
		return false
	}
	return w.ReserveLend(amount)
}

func (l *Ledger) SettleLent(id WindowID, principal, consumed int64) error {
	l.rotateMu.RLock()
	defer l.rotateMu.RUnlock()
	w := l.current.Load()
	if w.ID != id {
		return ErrWindowMismatch
	}
	if consumed < 0 || consumed > principal {
		return ErrInvalidSettlement
	}
	w.SettleLent(principal, consumed)
	return nil
}

func (l *Ledger) AddBorrowGrant(id WindowID, amount int64) error {
	l.rotateMu.RLock()
	defer l.rotateMu.RUnlock()
	w := l.current.Load()
	if w.ID != id {
		return ErrWindowMismatch
	}
	w.AddBorrowGrant(amount)
	return nil
}

func (l *Ledger) RecordBorrowAccepted() {
	l.current.Load().RecordBorrowAccepted()
}

func (l *Ledger) RecordRejected() {
	l.current.Load().RecordRejected()
}
