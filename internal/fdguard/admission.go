package fdguard

import (
	"context"
	"errors"
	"time"
)

func (g *Governor) acquire(ctx context.Context, priority Priority) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		g.mu.Lock()
		g.recordAcquireFailureLocked(priority, err)
		g.mu.Unlock()
		return err
	}
	wait := g.lowWait
	if priority == PriorityHigh {
		wait = g.highWait
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()

	for {
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			return ErrClosed
		}
		if g.canAdmitOpenLocked(priority) {
			g.opening++
			g.updatePeakLocked(g.estimateLocked())
			g.mu.Unlock()
			return nil
		}
		g.incWaitingLocked(priority)
		notify := g.notify
		g.mu.Unlock()

		var waitErr error
		select {
		case <-ctx.Done():
			waitErr = ctx.Err()
		case <-timer.C:
			waitErr = ErrPressure
			if priority == PriorityLow {
				waitErr = ErrDeferred
			}
		case <-notify:
		}

		g.mu.Lock()
		g.decWaitingLocked(priority)
		if priority == PriorityHigh && g.waitingHigh == 0 {
			g.signalLocked()
		}
		if waitErr != nil {
			g.recordAcquireFailureLocked(priority, waitErr)
			g.mu.Unlock()
			return waitErr
		}
		g.mu.Unlock()
	}
}

func (g *Governor) canAdmitOpenLocked(priority Priority) bool {
	estimated := g.estimateLocked()
	if priority == PriorityHigh {
		return estimated+1 <= g.cap
	}
	if g.waitingHigh > 0 {
		return false
	}
	return estimated+1+g.highReserve <= g.cap
}

func (g *Governor) incWaitingLocked(priority Priority) {
	if priority == PriorityHigh {
		g.waitingHigh++
		return
	}
	g.waitingLow++
}

func (g *Governor) decWaitingLocked(priority Priority) {
	if priority == PriorityHigh {
		if g.waitingHigh > 0 {
			g.waitingHigh--
		}
		return
	}
	if g.waitingLow > 0 {
		g.waitingLow--
	}
}

func (g *Governor) recordAcquireFailureLocked(priority Priority, err error) {
	if priority == PriorityHigh {
		g.highFailures++
		return
	}
	if errors.Is(err, ErrDeferred) {
		g.deferredLow++
		return
	}
	g.lowFailures++
}

func (g *Governor) AcquireConnection(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for {
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			return ErrClosed
		}
		estimated := g.estimateLocked()
		if g.activeConns < g.maxConnections && estimated+1 <= g.cap {
			g.activeConns++
			g.updatePeakLocked(g.estimateLocked())
			g.mu.Unlock()
			return nil
		}
		notify := g.notify
		g.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-notify:
		}
	}
}

func (g *Governor) ReleaseConnection() {
	g.mu.Lock()
	if g.activeConns > 0 {
		g.activeConns--
	}
	g.signalLocked()
	g.mu.Unlock()
}

func (g *Governor) LowPriorityShouldDefer() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.waitingHigh > 0 {
		return true
	}
	return g.maxConnections > 0 && g.activeConns*10 >= g.maxConnections*9
}

func (g *Governor) RecordLowDeferral() {
	g.mu.Lock()
	g.deferredLow++
	g.mu.Unlock()
}

func (g *Governor) releaseHandle() {
	g.mu.Lock()
	if g.held > 0 {
		g.held--
	}
	g.signalLocked()
	g.mu.Unlock()
}
