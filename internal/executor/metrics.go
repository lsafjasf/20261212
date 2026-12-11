package executor

import (
	"math"
	"sync/atomic"
	"time"
)

const (
	histogramMillis = 2048
	histogramSize   = histogramMillis + 1
)

// latencyHistogram is a fixed-size, allocation-free millisecond histogram.
// The last bucket is an overflow bucket; its exact maximum is tracked
// separately so percentiles remain honest for very slow attempts.
type latencyHistogram struct {
	buckets [histogramSize]atomic.Int64
	total   atomic.Int64
	sum     atomic.Int64
	max     atomic.Int64
}

func (h *latencyHistogram) observe(d time.Duration) {
	if d < 0 {
		d = 0
	}
	idx := int(d / time.Millisecond)
	if idx >= histogramSize {
		idx = histogramSize - 1
	}
	h.buckets[idx].Add(1)
	h.total.Add(1)
	h.sum.Add(int64(d))
	for {
		current := h.max.Load()
		if int64(d) <= current || h.max.CompareAndSwap(current, int64(d)) {
			break
		}
	}
}

func (h *latencyHistogram) percentile(p float64) time.Duration {
	total := h.total.Load()
	if total == 0 {
		return 0
	}
	if p < 0 {
		p = 0
	}
	if p > 1 {
		p = 1
	}
	rank := int64(math.Ceil(p * float64(total)))
	if rank < 1 {
		rank = 1
	}

	var seen int64
	for i := range h.buckets {
		seen += h.buckets[i].Load()
		if seen >= rank {
			if i == histogramSize-1 {
				return time.Duration(h.max.Load())
			}
			return time.Duration(i+1) * time.Millisecond
		}
	}
	return time.Duration(h.max.Load())
}

func (h *latencyHistogram) average() time.Duration {
	total := h.total.Load()
	if total == 0 {
		return 0
	}
	return time.Duration(h.sum.Load() / total)
}

type counters struct {
	firstSubmitted atomic.Int64
	firstAccepted  atomic.Int64
	firstRejected  atomic.Int64

	firstAttempts  atomic.Int64
	firstSucceeded atomic.Int64
	firstFailed    atomic.Int64
	firstExhausted atomic.Int64

	retryScheduled        atomic.Int64
	retryAttempts         atomic.Int64
	retryAttemptSucceeded atomic.Int64
	retryRecovered        atomic.Int64
	retryExhausted        atomic.Int64
	retryRejected         atomic.Int64
	retryDropped          atomic.Int64
}

// Snapshot is a consistent-enough point-in-time view for SLO reporting.
type Snapshot struct {
	FirstSubmitted int64
	FirstAccepted  int64
	FirstRejected  int64

	FirstAttempts  int64
	FirstSucceeded int64
	FirstFailed    int64
	FirstExhausted int64

	FirstP50 time.Duration
	FirstP90 time.Duration
	FirstP99 time.Duration
	FirstMax time.Duration
	FirstAvg time.Duration

	RetryScheduled        int64
	RetryAttempts         int64
	RetryAttemptSucceeded int64
	RetryRecovered        int64
	RetryExhausted        int64
	RetryRejected         int64
	RetryDropped          int64

	RetrySuccessRate   float64
	OverallSuccessRate float64

	FirstInFlight  int
	RetryInFlight  int
	FirstQueueLen  int
	RetryQueueLen  int
	DelayedRetries int

	BudgetTokens float64
	BudgetMax    float64
}
