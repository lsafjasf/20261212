package gateway

import (
	"math"
	"time"
)

// TierDemand is the live state used to allocate a tier's next quota.
type TierDemand struct {
	Active      int
	Queued      int
	ServiceEWMA time.Duration
}

// ComputeQuotas returns the maximum number of active handshakes allowed for
// each tier. Floors are reserved first; the remaining capacity is distributed
// by demand and, in adaptive mode, reduced for tiers whose recent handshakes
// exceed their expected service time.
func ComputeQuotas(
	capacity int,
	mode Mode,
	tiers map[Tier]TierPolicy,
	demands map[Tier]TierDemand,
	defaultSlow time.Duration,
) map[Tier]int {
	quotas := make(map[Tier]int, len(tierOrder))
	if capacity <= 0 {
		return quotas
	}

	floors, caps := quotaBounds(capacity, tiers)
	floorSum := 0
	for _, tier := range tierOrder {
		floorSum += floors[tier]
	}
	remaining := capacity - floorSum
	if remaining < 0 {
		remaining = 0
	}

	weights := make(map[Tier]float64, len(tierOrder))
	var weightSum float64
	for _, tier := range tierOrder {
		policy := tiers[tier]
		demand := demands[tier]
		if demand.Active+demand.Queued == 0 {
			continue
		}
		pressure := 1.0
		if mode == ModeAdaptive && demand.ServiceEWMA > 0 {
			limit := policy.SlowHandshake
			if limit <= 0 {
				limit = defaultSlow
			}
			pressure = float64(limit) / float64(demand.ServiceEWMA)
			pressure = math.Max(0.10, math.Min(1, pressure))
		}
		backlog := float64(demand.Queued) / float64(max(1, demand.Active))
		backlog = math.Min(2, backlog)
		weight := policy.Weight * pressure * (1 + backlog)
		weights[tier] = weight
		weightSum += weight
	}

	for pass := 0; pass < len(tierOrder)+1 && remaining > 0 && weightSum > 0; pass++ {
		distributed := 0
		activeWeight := 0.0
		for _, tier := range tierOrder {
			if weights[tier] > 0 && quotas[tier]+floors[tier] < caps[tier] {
				activeWeight += weights[tier]
			}
		}
		if activeWeight == 0 {
			break
		}
		for _, tier := range tierOrder {
			weight := weights[tier]
			if weight <= 0 {
				continue
			}
			base := floors[tier]
			current := quotas[tier] + base
			if current >= caps[tier] {
				continue
			}
			add := int(math.Floor(float64(remaining) * weight / activeWeight))
			if add > caps[tier]-current {
				add = caps[tier] - current
			}
			if add > 0 {
				quotas[tier] += add
				distributed += add
			}
		}
		if distributed == 0 {
			break
		}
		remaining -= distributed
	}

	for _, tier := range tierOrder {
		quota := floors[tier] + quotas[tier]
		if demand := demands[tier]; demand.Active > quota {
			quota = demand.Active
		}
		quotas[tier] = quota
	}
	return quotas
}

func quotaBounds(capacity int, tiers map[Tier]TierPolicy) (map[Tier]int, map[Tier]int) {
	floors := make(map[Tier]int, len(tierOrder))
	caps := make(map[Tier]int, len(tierOrder))
	sum := 0
	for _, tier := range tierOrder {
		policy := tiers[tier]
		floor := int(math.Round(float64(capacity) * policy.FloorShare))
		if floor == 0 && policy.FloorShare > 0 {
			floor = 1
		}
		ceiling := int(math.Floor(float64(capacity) * policy.MaxShare))
		if ceiling < floor {
			ceiling = floor
		}
		floors[tier] = floor
		caps[tier] = ceiling
		sum += floor
	}
	if sum <= capacity {
		return floors, caps
	}
	// Tiny test configurations cannot satisfy every configured floor. Preserve
	// the global hard cap and split the slots evenly for this snapshot.
	for _, tier := range tierOrder {
		floors[tier] = capacity / len(tierOrder)
		if caps[tier] < floors[tier] {
			caps[tier] = floors[tier]
		}
	}
	return floors, caps
}
