package quota

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// BrokerAccount is the control-plane mirror of a lender's window allocation.
type BrokerAccount struct {
	Region         RegionID `json:"region"`
	Window         WindowID `json:"window"`
	Quota          int64    `json:"quota"`
	LentPrincipal  int64    `json:"lent_principal"`
	BorrowConsumed int64    `json:"borrow_consumed"`
	ReturnedUnused int64    `json:"returned_unused"`
}

func (a BrokerAccount) Free() int64 {
	return a.Quota - a.LentPrincipal - a.BorrowConsumed
}

type BrokerSnapshot struct {
	Revision uint64                     `json:"revision"`
	Grants   []Grant                    `json:"grants"`
	Accounts map[RegionID]BrokerAccount `json:"accounts"`
}

// Broker is the authoritative grant registry. In a production deployment this
// role maps to a consensus-backed quota control plane; the prototype keeps the
// same state transitions and linearizable lock boundaries in-process.
type Broker struct {
	mu       sync.Mutex
	revision uint64
	nextID   uint64
	grants   map[GrantID]*Grant
	accounts map[RegionID]*BrokerAccount
}

func NewBroker() *Broker {
	return &Broker{
		grants:   make(map[GrantID]*Grant),
		accounts: make(map[RegionID]*BrokerAccount),
	}
}

func (b *Broker) NewGrantID() GrantID {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.nextID++
	return GrantID(fmt.Sprintf("grant-%012d", b.nextID))
}

func (b *Broker) RegisterAccount(region RegionID, window WindowID, quota int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.accounts[region] = &BrokerAccount{Region: region, Window: window, Quota: quota}
	b.revision++
}

func (b *Broker) AdvanceWindow(region RegionID, window WindowID, quota int64) {
	b.RegisterAccount(region, window, quota)
}

func (b *Broker) OpenGrant(grant Grant) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, exists := b.grants[grant.ID]; exists {
		return ErrUnknownGrant
	}
	if grant.Status != GrantActive {
		return ErrGrantNotActive
	}
	account, ok := b.accounts[grant.Lender]
	if !ok {
		account = &BrokerAccount{Region: grant.Lender, Window: grant.Window, Quota: 0}
		b.accounts[grant.Lender] = account
	}
	if account.Window != grant.Window {
		return ErrWindowMismatch
	}
	if account.Free() < grant.Amount {
		return ErrNoLendableQuota
	}

	copied := grant
	b.grants[grant.ID] = &copied
	account.LentPrincipal += grant.Amount
	b.revision++
	return nil
}

func (b *Broker) GetGrant(id GrantID) (Grant, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g, ok := b.grants[id]
	if !ok {
		return Grant{}, false
	}
	return *g, true
}

func (b *Broker) SettleGrant(id GrantID, consumed, unused int64, settledAt time.Time) (Grant, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g, ok := b.grants[id]
	if !ok {
		return Grant{}, ErrUnknownGrant
	}
	if g.Status == GrantReturned {
		return *g, nil
	}
	if consumed < 0 || unused < 0 || consumed+unused != g.Amount {
		return Grant{}, ErrInvalidSettlement
	}
	account := b.accounts[g.Lender]
	if account == nil || account.LentPrincipal < g.Amount {
		return Grant{}, ErrInvalidSettlement
	}

	g.Status = GrantReturned
	g.Consumed = consumed
	g.Unused = unused
	g.SettledAt = settledAt
	account.LentPrincipal -= g.Amount
	account.BorrowConsumed += consumed
	account.ReturnedUnused += unused
	b.revision++
	return *g, nil
}

func (b *Broker) Grants() []Grant {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := make([]Grant, 0, len(b.grants))
	for _, g := range b.grants {
		out = append(out, *g)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Sequence < out[j].Sequence })
	return out
}

func (b *Broker) Account(region RegionID) (BrokerAccount, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	a, ok := b.accounts[region]
	if !ok {
		return BrokerAccount{}, false
	}
	return *a, true
}

func (b *Broker) Revision() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.revision
}

func (b *Broker) Snapshot() BrokerSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	grants := make([]Grant, 0, len(b.grants))
	for _, g := range b.grants {
		grants = append(grants, *g)
	}
	sort.Slice(grants, func(i, j int) bool { return grants[i].Sequence < grants[j].Sequence })
	accounts := make(map[RegionID]BrokerAccount, len(b.accounts))
	for id, a := range b.accounts {
		accounts[id] = *a
	}
	return BrokerSnapshot{Revision: b.revision, Grants: grants, Accounts: accounts}
}
