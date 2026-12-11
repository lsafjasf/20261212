package observe

import (
	"math"
	"sync"
	"time"
)

const latencyBucketCount = 15

var latencyBoundsMS = [latencyBucketCount - 1]float64{
	1, 2, 5, 10, 20, 40, 60, 80, 100, 120, 150, 200, 500, 1000,
}

type Metrics struct {
	mu sync.Mutex

	healthyAttempts      uint64
	healthyOpenFailures  uint64
	requestCount         uint64
	lowDeferred          uint64
	lowOpenFailures      uint64
	latencyBuckets       [latencyBucketCount]uint64
	latencySumSeconds    float64
	longestHealthyMillis float64
}

type Snapshot struct {
	HealthyAttempts         uint64  `json:"healthy_attempts"`
	HealthyOpenFailures     uint64  `json:"healthy_open_failures"`
	HealthyOpenFailureRatio float64 `json:"healthy_open_failure_ratio"`
	HealthyP99Millis        float64 `json:"healthy_p99_ms"`
	LongestHealthyMillis    float64 `json:"healthy_max_ms"`
	RequestCount            uint64  `json:"request_count"`
	LowDeferred             uint64  `json:"low_priority_deferred"`
	LowOpenFailures         uint64  `json:"low_priority_open_failures"`
}

func New() *Metrics {
	return &Metrics{}
}

func (m *Metrics) ObserveHealthy(elapsed time.Duration, openFailed bool) {
	millis := float64(elapsed) / float64(time.Millisecond)
	index := len(latencyBoundsMS)
	for i, bound := range latencyBoundsMS {
		if millis <= bound {
			index = i
			break
		}
	}
	m.mu.Lock()
	m.healthyAttempts++
	m.requestCount++
	if openFailed {
		m.healthyOpenFailures++
	}
	m.latencyBuckets[index]++
	m.latencySumSeconds += elapsed.Seconds()
	if millis > m.longestHealthyMillis {
		m.longestHealthyMillis = millis
	}
	m.mu.Unlock()
}

func (m *Metrics) ObserveLowOpenFailure(deferred bool) {
	m.mu.Lock()
	m.requestCount++
	if deferred {
		m.lowDeferred++
	} else {
		m.lowOpenFailures++
	}
	m.mu.Unlock()
}

func (m *Metrics) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	failureRatio := 0.0
	if m.healthyAttempts > 0 {
		failureRatio = float64(m.healthyOpenFailures) / float64(m.healthyAttempts)
	}
	return Snapshot{
		HealthyAttempts:         m.healthyAttempts,
		HealthyOpenFailures:     m.healthyOpenFailures,
		HealthyOpenFailureRatio: failureRatio,
		HealthyP99Millis:        m.p99MillisLocked(),
		LongestHealthyMillis:    m.longestHealthyMillis,
		RequestCount:            m.requestCount,
		LowDeferred:             m.lowDeferred,
		LowOpenFailures:         m.lowOpenFailures,
	}
}

func (m *Metrics) p99MillisLocked() float64 {
	var total uint64
	for _, count := range m.latencyBuckets {
		total += count
	}
	if total == 0 {
		return 0
	}
	target := uint64(math.Ceil(float64(total) * 0.99))
	var cumulative uint64
	for i, count := range m.latencyBuckets {
		cumulative += count
		if cumulative < target {
			continue
		}
		if i == len(latencyBoundsMS) {
			if m.longestHealthyMillis > 0 {
				return m.longestHealthyMillis
			}
			return 1000
		}
		return latencyBoundsMS[i]
	}
	return 1000
}

func (m *Metrics) latencySnapshot() (buckets [latencyBucketCount]uint64, sum float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.latencyBuckets, m.latencySumSeconds
}
