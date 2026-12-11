package quota

import (
	"errors"
	"time"
)

var (
	ErrInvalidAmount      = errors.New("quota: amount must be positive")
	ErrInvalidWindow      = errors.New("quota: window id must be non-negative")
	ErrUnknownRegion      = errors.New("quota: unknown region")
	ErrUnknownGrant       = errors.New("quota: unknown borrow grant")
	ErrGrantNotActive     = errors.New("quota: borrow grant is not active")
	ErrNoLendableQuota    = errors.New("quota: lender has no lendable quota")
	ErrInvalidSettlement  = errors.New("quota: invalid grant settlement")
	ErrWindowMismatch     = errors.New("quota: grant window does not match current window")
	ErrConvergenceTimeout = errors.New("quota: cross-region state did not converge in time")
)

type RegionID string
type GrantID string
type WindowID int64

type Source string

const (
	SourceOwn    Source = "own"
	SourceBorrow Source = "borrow"
)

type GrantStatus string

const (
	GrantActive   GrantStatus = "active"
	GrantReturned GrantStatus = "returned"
)

type Config struct {
	WindowDuration      time.Duration
	ReconcileInterval   time.Duration
	ConvergenceDeadline time.Duration
	MessageLatency      time.Duration
}

func DefaultConfig() Config {
	return Config{
		WindowDuration:      time.Second,
		ReconcileInterval:   50 * time.Millisecond,
		ConvergenceDeadline: 12 * time.Second,
		MessageLatency:      5 * time.Millisecond,
	}
}

func (c Config) withDefaults() Config {
	if c.WindowDuration <= 0 {
		c.WindowDuration = time.Second
	}
	if c.ReconcileInterval <= 0 {
		c.ReconcileInterval = 50 * time.Millisecond
	}
	if c.ConvergenceDeadline <= 0 {
		c.ConvergenceDeadline = 12 * time.Second
	}
	if c.MessageLatency < 0 {
		c.MessageLatency = 0
	}
	return c
}

// WindowSnapshot is the immutable accounting view for one region/window.
type WindowSnapshot struct {
	Window         WindowID `json:"window"`
	Base           int64    `json:"base"`
	OwnUsed        int64    `json:"own_used"`
	ExternalUsed   int64    `json:"external_used"`
	LentReserved   int64    `json:"lent_reserved"`
	BorrowGranted  int64    `json:"borrow_granted"`
	BorrowConsumed int64    `json:"borrow_consumed"`
	Accepted       int64    `json:"accepted"`
	Rejected       int64    `json:"rejected"`
	Free           int64    `json:"free"`
}

func (s WindowSnapshot) NonNegative() bool {
	return s.Base >= 0 &&
		s.OwnUsed >= 0 && s.ExternalUsed >= 0 && s.LentReserved >= 0 &&
		s.BorrowGranted >= 0 && s.BorrowConsumed >= 0 &&
		s.Accepted >= 0 && s.Rejected >= 0 && s.Free >= 0
}

type Admission struct {
	Region RegionID `json:"region"`
	Window WindowID `json:"window"`
	Source Source   `json:"source"`
	OK     bool     `json:"ok"`
}

type Grant struct {
	ID        GrantID     `json:"id"`
	Window    WindowID    `json:"window"`
	Lender    RegionID    `json:"lender"`
	Borrower  RegionID    `json:"borrower"`
	Amount    int64       `json:"amount"`
	Consumed  int64       `json:"consumed"`
	Unused    int64       `json:"unused"`
	Status    GrantStatus `json:"status"`
	Sequence  uint64      `json:"sequence"`
	CreatedAt time.Time   `json:"created_at"`
	SettledAt time.Time   `json:"settled_at,omitempty"`
}

func (g Grant) Balanced() bool {
	return g.Amount >= 0 && g.Consumed >= 0 && g.Unused >= 0 &&
		g.Consumed+g.Unused == g.Amount
}
