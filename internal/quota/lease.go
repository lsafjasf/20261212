package quota

import "sync"
import "sync/atomic"

// Lease is a borrower-local, hard-capped slice of a cross-region grant.
// Consume never exceeds Amount, even under concurrent requests.
type Lease struct {
	ID        GrantID
	Window    WindowID
	Amount    int64
	remaining atomic.Int64
	consumed  atomic.Int64
}

func NewLease(grant Grant) *Lease {
	l := &Lease{ID: grant.ID, Window: grant.Window, Amount: grant.Amount}
	l.remaining.Store(grant.Amount)
	return l
}

func (l *Lease) Remaining() int64 { return l.remaining.Load() }
func (l *Lease) Consumed() int64  { return l.consumed.Load() }

func (l *Lease) Consume() bool {
	for {
		remaining := l.remaining.Load()
		if remaining <= 0 {
			return false
		}
		if l.remaining.CompareAndSwap(remaining, remaining-1) {
			l.consumed.Add(1)
			return true
		}
	}
}

func (l *Lease) Settlement() (consumed int64, unused int64) {
	consumed = l.consumed.Load()
	return consumed, l.Amount - consumed
}

// BorrowPool contains the active grants for one borrower region. The slice is
// copied under RLock so the request path never holds the pool mutex while
// performing CAS operations.
type BorrowPool struct {
	mu     sync.RWMutex
	leases []*Lease
	byID   map[GrantID]*Lease
}

func NewBorrowPool() *BorrowPool {
	return &BorrowPool{byID: make(map[GrantID]*Lease)}
}

func (p *BorrowPool) Add(lease *Lease) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, exists := p.byID[lease.ID]; exists {
		return
	}
	p.byID[lease.ID] = lease
	p.leases = append(p.leases, lease)
}

func (p *BorrowPool) Get(id GrantID) (*Lease, bool) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	l, ok := p.byID[id]
	return l, ok
}

func (p *BorrowPool) ActiveLeases() []*Lease {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]*Lease, len(p.leases))
	copy(out, p.leases)
	return out
}

func (p *BorrowPool) Consume() (*Lease, bool) {
	p.mu.RLock()
	leases := make([]*Lease, len(p.leases))
	copy(leases, p.leases)
	p.mu.RUnlock()

	for _, lease := range leases {
		if lease.Consume() {
			return lease, true
		}
	}
	return nil, false
}

func (p *BorrowPool) Remove(id GrantID) (*Lease, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	lease, ok := p.byID[id]
	if !ok {
		return nil, false
	}
	delete(p.byID, id)
	for i, candidate := range p.leases {
		if candidate.ID == id {
			p.leases = append(p.leases[:i], p.leases[i+1:]...)
			break
		}
	}
	return lease, true
}

func (p *BorrowPool) Len() int {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return len(p.leases)
}
