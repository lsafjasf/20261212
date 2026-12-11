package gateway

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrQueueTimeout     = errors.New("handshake admission queue timeout")
	ErrMemoryBudget     = errors.New("handshake buffer budget exhausted")
	ErrControllerClosed = errors.New("handshake controller closed")
)

type requestState uint8

const (
	requestQueued requestState = iota
	requestAdmitted
	requestAbandoned
)

type admissionResult struct {
	lease *Lease
	err   error
}

type admissionRequest struct {
	id        uint64
	tier      Tier
	arrivedAt time.Time
	state     requestState
	elem      *list.Element
	ch        chan admissionResult
	reserved  int64
	lease     *Lease
}

type tierState struct {
	policy TierPolicy
	active int
	queue  *list.List
	ewma   time.Duration
	stats  TierStats
}

// TierStats contains cumulative counters for one tier.
type TierStats struct {
	Offered       uint64
	Admitted      uint64
	Completed     uint64
	Failed        uint64
	QueueTimedOut uint64
}

// Snapshot is a point-in-time view of admission state.
type Snapshot struct {
	Mode        Mode
	Active      int
	Queued      int
	Sessions    int
	BufferBytes int64
	PeakBuffer  int64
	BudgetBytes int64
	Quotas      map[Tier]int
	Tiers       map[Tier]TierStats
	PolicyEpoch uint64
}

// Controller admits new handshakes into a bounded memory budget. It never
// owns or closes established sessions; Release only returns the handshake
// scratch allocation that was reserved by Acquire.
type Controller struct {
	mu sync.Mutex

	mode     Mode
	config   Config
	budget   *memoryBudget
	capacity int
	tiers    map[Tier]*tierState
	quotas   map[Tier]int
	active   int
	queued   int
	nextID   atomic.Uint64
	epoch    uint64
	closed   bool
}

// NewController validates the policy and creates an idle admission controller.
func NewController(cfg Config) (*Controller, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	cfg.Tiers = cloneTiers(cfg.Tiers)
	memorySlots := cfg.HandshakeBudgetBytes / cfg.HandshakeBufferBytes
	capacity := cfg.MaxConcurrent
	if memorySlots < int64(capacity) {
		capacity = int(memorySlots)
	}
	if capacity <= 0 {
		return nil, errors.New("handshake budget cannot hold one handshake")
	}

	c := &Controller{
		mode:     cfg.Mode,
		config:   cfg,
		budget:   newMemoryBudget(cfg.HandshakeBudgetBytes),
		capacity: capacity,
		tiers:    make(map[Tier]*tierState, len(tierOrder)),
		quotas:   make(map[Tier]int, len(tierOrder)),
		epoch:    1,
	}
	for _, tier := range tierOrder {
		c.tiers[tier] = &tierState{
			policy: cfg.Tiers[tier],
			queue:  list.New(),
		}
	}
	c.rebalanceLocked()
	return c, nil
}

// Acquire waits for a handshake slot. The returned Lease must be released
// after the handshake either succeeds or fails.
func (c *Controller) Acquire(ctx context.Context, tier Tier) (*Lease, error) {
	if !tier.valid() {
		return nil, fmt.Errorf("unknown tier %d", tier)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrControllerClosed
	}
	state := c.tiers[tier]
	entryBytes := c.config.QueueEntryBytes
	if !c.budget.tryReserve(entryBytes) {
		c.mu.Unlock()
		return nil, ErrMemoryBudget
	}
	req := &admissionRequest{
		id:        c.nextID.Add(1),
		tier:      tier,
		arrivedAt: time.Now(),
		state:     requestQueued,
		ch:        make(chan admissionResult, 1),
		reserved:  entryBytes,
	}
	req.elem = state.queue.PushBack(req)
	state.stats.Offered++
	c.queued++
	c.dispatchLocked()
	timeout := state.policy.QueueTimeout
	c.mu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case result := <-req.ch:
		return result.lease, result.err
	case <-ctx.Done():
		if lease := c.abandon(req); lease != nil {
			lease.Release(0, false)
		}
		return nil, ctx.Err()
	case <-timer.C:
		if lease := c.abandon(req); lease != nil {
			lease.Release(0, false)
		}
		return nil, ErrQueueTimeout
	}
}

func (c *Controller) abandon(req *admissionRequest) *Lease {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch req.state {
	case requestQueued:
		c.removeQueuedLocked(req)
		c.tiers[req.tier].stats.QueueTimedOut++
		req.state = requestAbandoned
		return nil
	case requestAdmitted:
		req.state = requestAbandoned
		lease := req.lease
		req.lease = nil
		return lease
	default:
		return nil
	}
}

func (c *Controller) removeQueuedLocked(req *admissionRequest) {
	state := c.tiers[req.tier]
	if req.elem != nil {
		state.queue.Remove(req.elem)
		req.elem = nil
	}
	if req.reserved > 0 {
		c.budget.release(req.reserved)
		req.reserved = 0
	}
	c.queued--
}

func (c *Controller) dispatchLocked() {
	c.rebalanceLocked()
	for c.active < c.capacity {
		req := c.nextEligibleLocked()
		if req == nil {
			return
		}
		state := c.tiers[req.tier]
		if req.elem != nil {
			state.queue.Remove(req.elem)
			req.elem = nil
		}
		if req.reserved > 0 {
			c.budget.release(req.reserved)
			req.reserved = 0
		}
		if !c.budget.tryReserve(c.config.HandshakeBufferBytes) {
			c.budget.tryReserve(c.config.QueueEntryBytes)
			req.reserved = c.config.QueueEntryBytes
			req.elem = state.queue.PushFront(req)
			return
		}
		c.queued--
		c.active++
		state.active++
		state.stats.Admitted++
		req.state = requestAdmitted
		req.lease = &Lease{
			controller: c,
			tier:       req.tier,
			reserved:   c.config.HandshakeBufferBytes,
			startedAt:  time.Now(),
		}
		req.ch <- admissionResult{lease: req.lease}
	}
}

func (c *Controller) nextEligibleLocked() *admissionRequest {
	for _, tier := range tierOrder {
		state := c.tiers[tier]
		if state.queue.Len() == 0 || state.active >= c.quotas[tier] {
			continue
		}
		return state.queue.Front().Value.(*admissionRequest)
	}
	return nil
}

func (c *Controller) rebalanceLocked() {
	demands := make(map[Tier]TierDemand, len(tierOrder))
	for _, tier := range tierOrder {
		state := c.tiers[tier]
		demands[tier] = TierDemand{
			Active:      state.active,
			Queued:      state.queue.Len(),
			ServiceEWMA: state.ewma,
		}
	}
	c.quotas = ComputeQuotas(c.capacity, c.mode, c.config.Tiers, demands, c.config.SlowHandshake)
}

func (c *Controller) releaseLease(lease *Lease, observed time.Duration, success bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed && lease.reserved == 0 {
		return
	}
	state := c.tiers[lease.tier]
	state.active--
	c.active--
	if observed > 0 {
		if state.ewma == 0 {
			state.ewma = observed
		} else {
			alpha := c.config.LatencyEWMAAlpha
			state.ewma = time.Duration(float64(state.ewma)*(1-alpha) + float64(observed)*alpha)
		}
	}
	state.stats.Completed++
	if !success {
		state.stats.Failed++
	}
	if lease.reserved > 0 {
		c.budget.release(lease.reserved)
		lease.reserved = 0
	}
	c.dispatchLocked()
}

// Reconfigure atomically updates the runtime mode and tier policy. In-flight
// leases keep their reservation and are not revoked.
func (c *Controller) Reconfigure(mode Mode, tiers map[Tier]TierPolicy) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reconfigureLocked(mode, tiers)
}

func (c *Controller) reconfigureLocked(mode Mode, tiers map[Tier]TierPolicy) error {
	if mode != ModeFixed && mode != ModeAdaptive {
		return fmt.Errorf("unknown mode %d", mode)
	}
	next := c.config
	next.Mode = mode
	if tiers == nil {
		next.Tiers = cloneTiers(c.config.Tiers)
	} else {
		next.Tiers = cloneTiers(tiers)
	}
	if err := next.validate(); err != nil {
		return err
	}
	if c.closed {
		return ErrControllerClosed
	}
	c.mode = mode
	c.config.Mode = mode
	c.config.Tiers = next.Tiers
	for _, tier := range tierOrder {
		c.tiers[tier].policy = next.Tiers[tier]
	}
	c.epoch++
	c.dispatchLocked()
	return nil
}

// SetMode switches between fixed and adaptive handshake capacity allocation.
func (c *Controller) SetMode(mode Mode) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reconfigureLocked(mode, nil)
}

// Snapshot returns a consistent view for dashboards and acceptance tests.
func (c *Controller) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	quotas := make(map[Tier]int, len(c.quotas))
	for tier, quota := range c.quotas {
		quotas[tier] = quota
	}
	stats := make(map[Tier]TierStats, len(c.tiers))
	for tier, state := range c.tiers {
		stats[tier] = state.stats
	}
	return Snapshot{
		Mode:        c.mode,
		Active:      c.active,
		Queued:      c.queued,
		BufferBytes: c.budget.bytes(),
		PeakBuffer:  c.budget.peakBytes(),
		BudgetBytes: c.config.HandshakeBudgetBytes,
		Quotas:      quotas,
		Tiers:       stats,
		PolicyEpoch: c.epoch,
	}
}

// Close rejects new handshakes, drains queued waiters, and leaves admitted
// leases (and therefore established sessions) untouched.
func (c *Controller) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	for _, tier := range tierOrder {
		state := c.tiers[tier]
		for elem := state.queue.Front(); elem != nil; elem = state.queue.Front() {
			req := elem.Value.(*admissionRequest)
			c.removeQueuedLocked(req)
			req.state = requestAbandoned
			req.ch <- admissionResult{err: ErrControllerClosed}
		}
	}
}
