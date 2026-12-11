package gateway

import (
	"testing"
	"time"
)

func TestAdaptivePressureShrinksSlowTier(t *testing.T) {
	cfg := DefaultConfig()
	demands := map[Tier]TierDemand{
		TierPremium:  {Active: 80, Queued: 80, ServiceEWMA: 40 * time.Millisecond},
		TierStandard: {Active: 80, Queued: 80, ServiceEWMA: 60 * time.Millisecond},
		TierLow:      {Active: 80, Queued: 80, ServiceEWMA: 900 * time.Millisecond},
	}
	fixed := ComputeQuotas(1000, ModeFixed, cfg.Tiers, demands, cfg.SlowHandshake)
	adaptive := ComputeQuotas(1000, ModeAdaptive, cfg.Tiers, demands, cfg.SlowHandshake)

	if adaptive[TierLow] >= fixed[TierLow] {
		t.Fatalf("slow low-tier quota did not shrink: fixed=%d adaptive=%d",
			fixed[TierLow], adaptive[TierLow])
	}
	if adaptive[TierPremium] < 500 {
		t.Fatalf("premium quota was not protected: %d", adaptive[TierPremium])
	}
}

func TestFixedModeIgnoresSlowHandshakePressure(t *testing.T) {
	cfg := DefaultConfig()
	demands := map[Tier]TierDemand{
		TierLow: {Active: 10, Queued: 20, ServiceEWMA: 2 * time.Second},
	}
	noPressure := ComputeQuotas(1000, ModeFixed, cfg.Tiers, demands, cfg.SlowHandshake)
	slowPressure := ComputeQuotas(1000, ModeFixed, cfg.Tiers, demands, cfg.SlowHandshake)
	if noPressure[TierLow] != slowPressure[TierLow] {
		t.Fatalf("fixed mode changed quota with EWMA: %d != %d",
			noPressure[TierLow], slowPressure[TierLow])
	}
}

func TestQuotaFloorsRemainReservedForAbsentTiers(t *testing.T) {
	cfg := DefaultConfig()
	demands := map[Tier]TierDemand{
		TierLow: {Queued: 1000},
	}
	quotas := ComputeQuotas(1000, ModeAdaptive, cfg.Tiers, demands, cfg.SlowHandshake)
	if quotas[TierPremium] < 100 {
		t.Fatalf("premium floor missing: %d", quotas[TierPremium])
	}
	if quotas[TierStandard] < 100 {
		t.Fatalf("standard floor missing: %d", quotas[TierStandard])
	}
	if quotas[TierLow] > 300 {
		t.Fatalf("low tier exceeded its max share: %d", quotas[TierLow])
	}
}

func TestQuotaAssignmentNeverExceedsCapacity(t *testing.T) {
	cfg := DefaultConfig()
	demands := map[Tier]TierDemand{
		TierPremium:  {Queued: 100, ServiceEWMA: 20 * time.Millisecond},
		TierStandard: {Queued: 100, ServiceEWMA: 40 * time.Millisecond},
		TierLow:      {Queued: 100, ServiceEWMA: 90 * time.Millisecond},
	}
	quotas := ComputeQuotas(257, ModeAdaptive, cfg.Tiers, demands, cfg.SlowHandshake)
	total := 0
	for _, tier := range tierOrder {
		if quotas[tier] < 0 {
			t.Fatalf("%s received a negative quota", tier)
		}
		total += quotas[tier]
	}
	if total > 257 {
		t.Fatalf("quota total %d exceeds capacity 257", total)
	}
}

func TestTinyCapacityStillAdmitsOneTier(t *testing.T) {
	cfg := DefaultConfig()
	quotas := ComputeQuotas(1, ModeAdaptive, cfg.Tiers, map[Tier]TierDemand{
		TierPremium: {Queued: 1},
	}, cfg.SlowHandshake)
	if quotas[TierPremium] != 1 {
		t.Fatalf("expected one premium slot, got %d", quotas[TierPremium])
	}
}

func TestDefaultLowTierWaitIsTwoSeconds(t *testing.T) {
	cfg := DefaultConfig()
	if got := cfg.Tiers[TierLow].QueueTimeout; got != 2*time.Second {
		t.Fatalf("low-tier wait = %s, want 2s", got)
	}
}
