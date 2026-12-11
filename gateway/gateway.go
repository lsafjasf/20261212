package gateway

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// GatewayConfig wires the handshake admission lane and the independent push
// lane. The two lanes deliberately have no shared semaphore.
type GatewayConfig struct {
	Handshake Config
	Push      PushConfig
}

// Session is an established long connection. Admission policy changes never
// mutate this record.
type Session struct {
	ID            string
	Tier          Tier
	EstablishedAt time.Time
}

// Gateway exposes the two production-facing operations: complete a new
// handshake and push data to an already established session.
type Gateway struct {
	admission *Controller
	push      *PushDispatcher
	nextID    atomic.Uint64

	mu       sync.RWMutex
	sessions map[string]Session
	closed   bool
}

// NewGateway creates both lanes. Push workers are reserved even when the
// handshake controller is fully saturated.
func NewGateway(cfg GatewayConfig) (*Gateway, error) {
	admission, err := NewController(cfg.Handshake)
	if err != nil {
		return nil, fmt.Errorf("handshake controller: %w", err)
	}
	push, err := NewPushDispatcher(cfg.Push)
	if err != nil {
		return nil, fmt.Errorf("push dispatcher: %w", err)
	}
	return &Gateway{
		admission: admission,
		push:      push,
		sessions:  make(map[string]Session),
	}, nil
}

// Handshake runs fn while holding a handshake buffer reservation. A session is
// published only after fn succeeds; failures and queue timeouts never create
// or close an existing session.
func (g *Gateway) Handshake(
	ctx context.Context,
	tier Tier,
	fn func(context.Context, *Lease) error,
) (Session, error) {
	if fn == nil {
		return Session{}, errors.New("handshake function is required")
	}
	lease, err := g.admission.Acquire(ctx, tier)
	if err != nil {
		return Session{}, err
	}
	started := lease.StartedAt()
	err = fn(ctx, lease)
	lease.Release(time.Since(started), err == nil)
	if err != nil {
		return Session{}, err
	}

	session := Session{
		ID:            fmt.Sprintf("session-%d", g.nextID.Add(1)),
		Tier:          tier,
		EstablishedAt: time.Now(),
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return Session{}, ErrControllerClosed
	}
	g.sessions[session.ID] = session
	return session, nil
}

// Push sends data through the reserved push lane after validating that the
// session is still established.
func (g *Gateway) Push(ctx context.Context, sessionID string, payload []byte) error {
	g.mu.RLock()
	_, ok := g.sessions[sessionID]
	closed := g.closed
	g.mu.RUnlock()
	if closed {
		return ErrControllerClosed
	}
	if !ok {
		return fmt.Errorf("unknown session %q", sessionID)
	}
	return g.push.Submit(ctx, Push{SessionID: sessionID, Payload: payload})
}

// Session returns an established session by ID.
func (g *Gateway) Session(id string) (Session, bool) {
	g.mu.RLock()
	defer g.mu.RUnlock()
	session, ok := g.sessions[id]
	return session, ok
}

// SessionCount returns the number of established long connections.
func (g *Gateway) SessionCount() int {
	g.mu.RLock()
	defer g.mu.RUnlock()
	return len(g.sessions)
}

// Reconfigure changes only new-handshake capacity. Every established session
// remains registered and usable.
func (g *Gateway) Reconfigure(mode Mode, tiers map[Tier]TierPolicy) error {
	return g.admission.Reconfigure(mode, tiers)
}

// Snapshot returns admission counters and the current established-session
// count without mutating either lane.
func (g *Gateway) Snapshot() Snapshot {
	snapshot := g.admission.Snapshot()
	snapshot.Sessions = g.SessionCount()
	return snapshot
}

// Close drains queued handshakes and stops the push workers. It is not used
// for policy changes; runtime reconfiguration never calls it.
func (g *Gateway) Close(ctx context.Context) error {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return nil
	}
	g.closed = true
	g.mu.Unlock()

	g.admission.Close()
	return g.push.Close(ctx)
}
