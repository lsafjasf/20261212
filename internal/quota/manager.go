package quota

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

type LoanRequest struct {
	Lender   RegionID
	Borrower RegionID
	Window   WindowID
	Amount   int64
}

// Manager is the in-process cross-region quota control and data plane.
// The hot Allow path never calls the broker or performs network I/O; it only
// checks the local window ledger and already-applied borrower leases.
type Manager struct {
	cfg     Config
	broker  *Broker
	now     func() time.Time
	seq     atomic.Uint64
	barrier sync.RWMutex

	mu      sync.RWMutex
	ledgers map[RegionID]*Ledger
	pools   map[RegionID]*BorrowPool
}

func NewManager(cfg Config) *Manager {
	cfg = cfg.withDefaults()
	return &Manager{
		cfg:     cfg,
		broker:  NewBroker(),
		now:     time.Now,
		ledgers: make(map[RegionID]*Ledger),
		pools:   make(map[RegionID]*BorrowPool),
	}
}

func NewManagerWithClock(cfg Config, now func() time.Time) *Manager {
	m := NewManager(cfg)
	if now != nil {
		m.now = now
	}
	return m
}

func (m *Manager) Config() Config  { return m.cfg }
func (m *Manager) Broker() *Broker { return m.broker }

func (m *Manager) RegisterRegion(id RegionID, baseQuota int64) *Ledger {
	m.mu.Lock()
	defer m.mu.Unlock()
	if ledger, ok := m.ledgers[id]; ok {
		return ledger
	}
	ledger := NewLedger(id, baseQuota)
	m.ledgers[id] = ledger
	m.pools[id] = NewBorrowPool()
	m.broker.RegisterAccount(id, 0, baseQuota)
	return ledger
}

func (m *Manager) Ledger(id RegionID) (*Ledger, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	l, ok := m.ledgers[id]
	return l, ok
}

func (m *Manager) Pool(id RegionID) (*BorrowPool, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	p, ok := m.pools[id]
	return p, ok
}

func (m *Manager) regions() []RegionID {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ids := make([]RegionID, 0, len(m.ledgers))
	for id := range m.ledgers {
		ids = append(ids, id)
	}
	return ids
}

// Borrow reserves lender quota and installs a hard-capped local lease at the
// borrower. The lender reservation is taken before the grant is visible.
func (m *Manager) Borrow(req LoanRequest) (Grant, error) {
	if req.Amount <= 0 {
		return Grant{}, ErrInvalidAmount
	}
	if req.Lender == "" || req.Borrower == "" {
		return Grant{}, ErrUnknownRegion
	}
	if req.Lender == req.Borrower {
		return Grant{}, ErrUnknownRegion
	}
	if req.Window < 0 {
		return Grant{}, ErrInvalidWindow
	}

	m.barrier.RLock()
	defer m.barrier.RUnlock()

	lender, ok := m.Ledger(req.Lender)
	if !ok {
		return Grant{}, fmt.Errorf("%w: %s", ErrUnknownRegion, req.Lender)
	}
	borrower, ok := m.Ledger(req.Borrower)
	if !ok {
		return Grant{}, fmt.Errorf("%w: %s", ErrUnknownRegion, req.Borrower)
	}
	pool, ok := m.Pool(req.Borrower)
	if !ok {
		return Grant{}, ErrUnknownRegion
	}

	if !lender.ReserveLend(req.Window, req.Amount) {
		return Grant{}, ErrNoLendableQuota
	}

	sequence := m.seq.Add(1)
	grant := Grant{
		ID:        GrantID(fmt.Sprintf("grant-%012d", sequence)),
		Window:    req.Window,
		Lender:    req.Lender,
		Borrower:  req.Borrower,
		Amount:    req.Amount,
		Status:    GrantActive,
		Sequence:  sequence,
		CreatedAt: m.now(),
	}
	if err := m.broker.OpenGrant(grant); err != nil {
		_ = lender.ReleaseLend(req.Window, req.Amount)
		return Grant{}, err
	}

	if err := borrower.AddBorrowGrant(req.Window, req.Amount); err != nil {
		_, _ = m.broker.SettleGrant(grant.ID, 0, req.Amount, m.now())
		_ = lender.SettleLent(req.Window, req.Amount, 0)
		return Grant{}, err
	}
	pool.Add(NewLease(grant))
	return grant, nil
}

// Return closes a grant after draining in-flight Allow calls through the
// manager barrier. It is idempotent: returning an already settled grant
// returns the stored settlement without changing balances again.
func (m *Manager) Return(id GrantID) (Grant, error) {
	m.barrier.Lock()
	defer m.barrier.Unlock()

	grant, ok := m.broker.GetGrant(id)
	if !ok {
		return Grant{}, ErrUnknownGrant
	}
	if grant.Status == GrantReturned {
		return grant, nil
	}

	lender, ok := m.Ledger(grant.Lender)
	if !ok {
		return Grant{}, fmt.Errorf("%w: %s", ErrUnknownRegion, grant.Lender)
	}
	if _, ok := m.Ledger(grant.Borrower); !ok {
		return Grant{}, fmt.Errorf("%w: %s", ErrUnknownRegion, grant.Borrower)
	}
	pool, ok := m.Pool(grant.Borrower)
	if !ok {
		return Grant{}, ErrUnknownRegion
	}
	lease, ok := pool.Get(id)
	if !ok {
		return Grant{}, ErrUnknownGrant
	}

	consumed, unused := lease.Settlement()
	if consumed+unused != grant.Amount {
		return Grant{}, ErrInvalidSettlement
	}
	if err := lender.SettleLent(grant.Window, grant.Amount, consumed); err != nil {
		return Grant{}, err
	}
	pool.Remove(id)
	return m.broker.SettleGrant(id, consumed, unused, m.now())
}

// Allow is the request admission hot path. Own quota is consumed first; only
// when it is exhausted does the request consume a borrowed lease.
func (m *Manager) Allow(region RegionID) Admission {
	m.barrier.RLock()
	defer m.barrier.RUnlock()

	ledger, ok := m.Ledger(region)
	if !ok {
		return Admission{Region: region, OK: false}
	}
	pool, ok := m.Pool(region)
	if !ok {
		return Admission{Region: region, OK: false}
	}
	return ledger.AdmitWithPool(pool)
}

// RotateWindows advances every registered region to the same logical window.
// Active loans must be returned first; otherwise the old-window grants remain
// in the registry and the caller gets ErrGrantNotActive-like state from broker.
func (m *Manager) RotateWindows(id WindowID) error {
	m.barrier.Lock()
	defer m.barrier.Unlock()

	for _, grant := range m.broker.Grants() {
		if grant.Status == GrantActive {
			return ErrGrantNotActive
		}
	}
	for _, region := range m.regions() {
		ledger, _ := m.Ledger(region)
		if _, changed, err := ledger.Rotate(id); err != nil {
			return err
		} else if changed {
			m.broker.AdvanceWindow(region, id, ledger.Base())
		}
	}
	return nil
}

// ReleaseLend releases a reservation without settlement. It is used by the
// ledger rollback path and is not part of the normal borrow/return protocol.
func (l *Ledger) ReleaseLend(id WindowID, amount int64) error {
	l.rotateMu.RLock()
	defer l.rotateMu.RUnlock()
	w := l.current.Load()
	if w.ID != id {
		return ErrWindowMismatch
	}
	w.ReleaseLendReservation(amount)
	return nil
}

// AdmitWithPool performs one linearizable admission against a window and its
// borrower leases while holding the window rotation read barrier.
func (l *Ledger) AdmitWithPool(pool *BorrowPool) Admission {
	l.rotateMu.RLock()
	defer l.rotateMu.RUnlock()

	w := l.current.Load()
	if w.TryAdmitOwn() {
		return Admission{Region: l.region, Window: w.ID, Source: SourceOwn, OK: true}
	}
	if pool != nil {
		if _, ok := pool.Consume(); ok {
			w.RecordBorrowAccepted()
			return Admission{Region: l.region, Window: w.ID, Source: SourceBorrow, OK: true}
		}
	}
	w.RecordRejected()
	return Admission{Region: l.region, Window: w.ID, Source: "", OK: false}
}
