package registry

import (
	"context"
	"time"
)

// ReleaseRule decides when a pending release is confirmed. The active rule
// can be swapped at runtime via Registry.SwapRule; handovers already in
// flight keep the rule they started with.
type ReleaseRule interface {
	Name() string
	Confirm(ctx context.Context, res *Resource, r *Registry) error
}

// ImmediateRule confirms releases as soon as the handover begins.
type ImmediateRule struct{}

// Name implements ReleaseRule.
func (ImmediateRule) Name() string { return "immediate" }

// Confirm implements ReleaseRule.
func (ImmediateRule) Confirm(context.Context, *Resource, *Registry) error { return nil }

// DeferredRule confirms releases after a per-class delay. Background groups
// may be deferred, healthy tenants should use a small or zero delay.
type DeferredRule struct {
	ForegroundDelay time.Duration
	BackgroundDelay time.Duration
}

// Name implements ReleaseRule.
func (DeferredRule) Name() string { return "deferred" }

// Confirm implements ReleaseRule.
func (d DeferredRule) Confirm(ctx context.Context, res *Resource, _ *Registry) error {
	delay := d.ForegroundDelay
	if res.OwnerClass() == Background {
		delay = d.BackgroundDelay
	}
	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// AckRule waits for the successor group to acknowledge the handover, falling
// back to Fallback (or confirming) after Timeout.
type AckRule struct {
	Timeout  time.Duration
	Fallback ReleaseRule
}

// Name implements ReleaseRule.
func (AckRule) Name() string { return "ack" }

// Confirm implements ReleaseRule.
func (a AckRule) Confirm(ctx context.Context, res *Resource, r *Registry) error {
	timeout := a.Timeout
	if timeout <= 0 {
		timeout = time.Second
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-res.ackCh:
		return nil
	case <-timer.C:
		if a.Fallback != nil {
			return a.Fallback.Confirm(ctx, res, r)
		}
		return nil
	}
}

// ClassRule dispatches to a different rule per owner class.
type ClassRule struct {
	Foreground ReleaseRule
	Background ReleaseRule
}

// Name implements ReleaseRule.
func (c ClassRule) Name() string {
	return "class:" + c.ruleFor(Foreground).Name() + "/" + c.ruleFor(Background).Name()
}

func (c ClassRule) ruleFor(cls GroupClass) ReleaseRule {
	if cls == Background && c.Background != nil {
		return c.Background
	}
	if c.Foreground != nil {
		return c.Foreground
	}
	return ImmediateRule{}
}

// Confirm implements ReleaseRule.
func (c ClassRule) Confirm(ctx context.Context, res *Resource, r *Registry) error {
	return c.ruleFor(res.OwnerClass()).Confirm(ctx, res, r)
}
