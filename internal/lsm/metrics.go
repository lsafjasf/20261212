package lsm

import (
	"sort"
	"time"
)

// SummariseDurations computes the latency summary for a sample set.
func SummariseDurations(samples []time.Duration) DurationStats {
	return summariseDurations(samples)
}

// percentile returns the p-th percentile (0..1) of durations using the nearest
// rank method. The input slice is sorted in place.
func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	if p <= 0 {
		return samples[0]
	}
	if p >= 1 {
		return samples[len(samples)-1]
	}
	idx := int(float64(len(samples)-1)*p + 0.5)
	if idx >= len(samples) {
		idx = len(samples) - 1
	}
	return samples[idx]
}

// DurationStats is the latency summary used by the acceptance benchmark.
type DurationStats struct {
	Count  int     `json:"count"`
	MinMS  float64 `json:"min_ms"`
	P50MS  float64 `json:"p50_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	MaxMS  float64 `json:"max_ms"`
	MeanMS float64 `json:"mean_ms"`
}

func summariseDurations(samples []time.Duration) DurationStats {
	if len(samples) == 0 {
		return DurationStats{}
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000.0 }
	return DurationStats{
		Count:  len(sorted),
		MinMS:  ms(sorted[0]),
		P50MS:  ms(percentile(sorted, 0.50)),
		P95MS:  ms(percentile(sorted, 0.95)),
		P99MS:  ms(percentile(sorted, 0.99)),
		MaxMS:  ms(sorted[len(sorted)-1]),
		MeanMS: ms(sum / time.Duration(len(sorted))),
	}
}
