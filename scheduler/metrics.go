package scheduler

import (
	"sort"
	"time"
)

type Metrics struct {
	Scope                   InheritanceScope  `json:"scope"`
	Workers                 int               `json:"workers"`
	ActiveWorkers           int               `json:"active_workers"`
	QueuedJobs              int               `json:"queued_jobs"`
	LockWaiters             int               `json:"lock_waiters"`
	Locks                   map[string]string `json:"locks"`
	SubmittedJobs           int64             `json:"submitted_jobs"`
	CompletedJobs           int64             `json:"completed_jobs"`
	FailedJobs              int64             `json:"failed_jobs"`
	ExecutedSteps           int64             `json:"executed_steps"`
	DuplicateSubmissions    int64             `json:"duplicate_submissions"`
	DuplicateExecutions     int64             `json:"duplicate_executions"`
	LockOwnershipErrors     int64             `json:"lock_ownership_errors"`
	ScopeChanges            int64             `json:"scope_changes"`
	HighPrioritySamples     int               `json:"high_priority_samples"`
	HighPriorityP99         time.Duration     `json:"high_priority_p99_ns"`
	HighPriorityMax         time.Duration     `json:"high_priority_max_ns"`
	LowPriorityDeadline     time.Duration     `json:"low_priority_deadline_ns"`
	CPUParallelismLimit     int               `json:"cpu_parallelism_limit"`
	InvariantViolationCount int64             `json:"invariant_violation_count"`
}

type metricsState struct {
	metrics Metrics
	latency latencyWindow
}

func newMetricsState(config Config) metricsState {
	return metricsState{
		metrics: Metrics{
			Workers:             config.Workers,
			Locks:               make(map[string]string),
			LowPriorityDeadline: config.LowPriorityDeadline,
			CPUParallelismLimit: config.Workers,
		},
		latency: latencyWindow{values: make([]time.Duration, config.LatencyWindow)},
	}
}

func (m *metricsState) recordLatency(value time.Duration) {
	m.latency.add(value)
	m.metrics.HighPrioritySamples = m.latency.len()
	m.metrics.HighPriorityP99 = m.latency.percentile(0.99)
	m.metrics.HighPriorityMax = m.latency.maximum()
}

type latencyWindow struct {
	values []time.Duration
	next   int
	count  int
}

func (w *latencyWindow) add(value time.Duration) {
	if len(w.values) == 0 {
		return
	}
	w.values[w.next] = value
	w.next = (w.next + 1) % len(w.values)
	if w.count < len(w.values) {
		w.count++
	}
}

func (w *latencyWindow) len() int { return w.count }

func (w *latencyWindow) percentile(fraction float64) time.Duration {
	if w.count == 0 {
		return 0
	}
	values := make([]time.Duration, w.count)
	copy(values, w.values[:w.count])
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	index := int(float64(w.count)*fraction+0.999999) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(values) {
		index = len(values) - 1
	}
	return values[index]
}

func (w *latencyWindow) maximum() time.Duration {
	var max time.Duration
	for _, value := range w.values[:w.count] {
		if value > max {
			max = value
		}
	}
	return max
}
