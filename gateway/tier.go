package gateway

import (
	"errors"
	"fmt"
	"time"
)

// Tier is the admission class assigned to a client before the handshake starts.
type Tier uint8

const (
	TierPremium Tier = iota
	TierStandard
	TierLow
)

var tierOrder = [...]Tier{TierPremium, TierStandard, TierLow}

func (t Tier) String() string {
	switch t {
	case TierPremium:
		return "premium"
	case TierStandard:
		return "standard"
	case TierLow:
		return "low"
	default:
		return fmt.Sprintf("tier(%d)", t)
	}
}

func (t Tier) valid() bool {
	return t <= TierLow
}

// Mode controls whether live handshake latency may reduce a tier's quota.
type Mode uint8

const (
	// ModeFixed keeps the configured weights while still reallocating idle
	// capacity according to current demand.
	ModeFixed Mode = iota
	// ModeAdaptive additionally applies slow-handshake pressure per tier.
	ModeAdaptive
)

func (m Mode) String() string {
	if m == ModeAdaptive {
		return "adaptive"
	}
	return "fixed"
}

// TierPolicy describes the protected and elastic capacity of one tier.
type TierPolicy struct {
	Weight        float64
	FloorShare    float64
	MaxShare      float64
	QueueTimeout  time.Duration
	SlowHandshake time.Duration
}

// Config contains the hard limits and the initial runtime policy.
type Config struct {
	MaxConcurrent        int
	HandshakeBudgetBytes int64
	HandshakeBufferBytes int64
	QueueEntryBytes      int64
	SlowHandshake        time.Duration
	LatencyEWMAAlpha     float64
	Mode                 Mode
	Tiers                map[Tier]TierPolicy
}

const (
	// DefaultHandshakeBudget is the production handshake memory ceiling: 384 MiB.
	DefaultHandshakeBudget int64 = 384 << 20
	defaultHandshakeBuffer int64 = 256 << 10
	defaultQueueEntry      int64 = 4 << 10
)

// DefaultConfig returns a conservative policy that protects interactive tiers
// while allowing low-tier handshakes to wait for up to two seconds.
func DefaultConfig() Config {
	return Config{
		MaxConcurrent:        1536,
		HandshakeBudgetBytes: DefaultHandshakeBudget,
		HandshakeBufferBytes: defaultHandshakeBuffer,
		QueueEntryBytes:      defaultQueueEntry,
		SlowHandshake:        120 * time.Millisecond,
		LatencyEWMAAlpha:     0.2,
		Mode:                 ModeAdaptive,
		Tiers: map[Tier]TierPolicy{
			TierPremium: {
				Weight:        4,
				FloorShare:    0.10,
				MaxShare:      0.60,
				QueueTimeout:  time.Second,
				SlowHandshake: 120 * time.Millisecond,
			},
			TierStandard: {
				Weight:        2,
				FloorShare:    0.10,
				MaxShare:      0.45,
				QueueTimeout:  time.Second,
				SlowHandshake: 120 * time.Millisecond,
			},
			TierLow: {
				Weight:        1,
				FloorShare:    0.05,
				MaxShare:      0.30,
				QueueTimeout:  2 * time.Second,
				SlowHandshake: 120 * time.Millisecond,
			},
		},
	}
}

func (c Config) validate() error {
	if c.MaxConcurrent <= 0 {
		return errors.New("MaxConcurrent must be positive")
	}
	if c.HandshakeBudgetBytes <= 0 || c.HandshakeBufferBytes <= 0 || c.QueueEntryBytes <= 0 {
		return errors.New("handshake and queue buffer sizes must be positive")
	}
	if c.HandshakeBufferBytes > c.HandshakeBudgetBytes {
		return errors.New("HandshakeBufferBytes exceeds total budget")
	}
	if c.SlowHandshake <= 0 || c.LatencyEWMAAlpha <= 0 || c.LatencyEWMAAlpha > 1 {
		return errors.New("slow handshake threshold and EWMA alpha are invalid")
	}
	if c.Mode != ModeFixed && c.Mode != ModeAdaptive {
		return fmt.Errorf("unknown mode %d", c.Mode)
	}
	var floorSum float64
	for _, tier := range tierOrder {
		p, ok := c.Tiers[tier]
		if !ok {
			return fmt.Errorf("missing policy for %s", tier)
		}
		if p.Weight <= 0 || p.MaxShare <= 0 || p.MaxShare > 1 || p.FloorShare < 0 {
			return fmt.Errorf("invalid policy for %s", tier)
		}
		if p.FloorShare > p.MaxShare {
			return fmt.Errorf("%s floor exceeds max share", tier)
		}
		if p.QueueTimeout <= 0 || p.SlowHandshake <= 0 {
			return fmt.Errorf("%s timeout is not positive", tier)
		}
		floorSum += p.FloorShare
	}
	if floorSum > 0.90 {
		return fmt.Errorf("tier floors consume %.2f of capacity", floorSum)
	}
	return nil
}

func cloneTiers(src map[Tier]TierPolicy) map[Tier]TierPolicy {
	dst := make(map[Tier]TierPolicy, len(src))
	for tier, policy := range src {
		dst[tier] = policy
	}
	return dst
}
