package rangefilter

import "sync/atomic"

type Metrics struct {
	Lookups              atomic.Uint64
	RangeRejected        atomic.Uint64
	FilterNegative       atomic.Uint64
	BloomPositive        atomic.Uint64
	ExactHits            atomic.Uint64
	ExistingMisses       atomic.Uint64
	FalsePositives       atomic.Uint64
	Adjustments          atomic.Uint64
	RebuildDurationNanos atomic.Int64
}

type MetricsSnapshot struct {
	Lookups                   uint64  `json:"lookups"`
	RangeRejected             uint64  `json:"range_rejected"`
	FilterNegative            uint64  `json:"filter_negative"`
	BloomPositive             uint64  `json:"bloom_positive"`
	ExactHits                 uint64  `json:"exact_hits"`
	ExistingMisses            uint64  `json:"existing_misses"`
	FalsePositives            uint64  `json:"false_positives"`
	Adjustments               uint64  `json:"adjustments"`
	RebuildDurationMS         float64 `json:"rebuild_duration_ms"`
	ObservedFalsePositiveRate float64 `json:"observed_false_positive_rate"`
	FilterRejectionRate       float64 `json:"filter_rejection_rate"`
}

func NewMetrics() *Metrics {
	return &Metrics{}
}

func (metrics *Metrics) Reset() {
	metrics.Lookups.Store(0)
	metrics.RangeRejected.Store(0)
	metrics.FilterNegative.Store(0)
	metrics.BloomPositive.Store(0)
	metrics.ExactHits.Store(0)
	metrics.ExistingMisses.Store(0)
	metrics.FalsePositives.Store(0)
	metrics.Adjustments.Store(0)
	metrics.RebuildDurationNanos.Store(0)
}

func (metrics *Metrics) Snapshot() MetricsSnapshot {
	lookups := metrics.Lookups.Load()
	falsePositives := metrics.FalsePositives.Load()
	filterNegative := metrics.FilterNegative.Load()
	snapshot := MetricsSnapshot{
		Lookups:           lookups,
		RangeRejected:     metrics.RangeRejected.Load(),
		FilterNegative:    filterNegative,
		BloomPositive:     metrics.BloomPositive.Load(),
		ExactHits:         metrics.ExactHits.Load(),
		ExistingMisses:    metrics.ExistingMisses.Load(),
		FalsePositives:    falsePositives,
		Adjustments:       metrics.Adjustments.Load(),
		RebuildDurationMS: float64(metrics.RebuildDurationNanos.Load()) / 1e6,
	}
	if probeDenominator := snapshot.BloomPositive; probeDenominator > 0 {
		snapshot.ObservedFalsePositiveRate = float64(falsePositives) / float64(probeDenominator)
	}
	if lookups > 0 {
		snapshot.FilterRejectionRate = float64(filterNegative+snapshot.RangeRejected) / float64(lookups)
	}
	return snapshot
}
