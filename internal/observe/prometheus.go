package observe

import (
	"fmt"
	"strings"

	"fdguard/internal/fdguard"
)

func (m *Metrics) Prometheus(gs fdguard.Stats) string {
	snapshot := m.Snapshot()
	buckets, sum := m.latencySnapshot()
	var b strings.Builder

	writeGauge := func(name, help string, value any) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n%s %v\n", name, help, name, name, value)
	}
	writeCounter := func(name, help string, value uint64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, value)
	}

	writeGauge("fdguard_fd_baseline", "Capacity baseline used for the 120% bound.", gs.BaselineFDs)
	writeGauge("fdguard_fd_cap", "Maximum total process file descriptors admitted.", gs.CapFDs)
	writeGauge("fdguard_fd_current", "Most recent sampled process file descriptor count.", gs.SampledFDs)
	writeGauge("fdguard_fd_estimated", "Conservative current descriptor estimate including reservations.", gs.EstimatedFDs)
	writeGauge("fdguard_fd_peak", "Peak observed or admitted process file descriptor count.", gs.PeakFDs)
	writeGauge("fdguard_fd_peak_ratio", "Peak file descriptor count divided by baseline.", gs.PeakRatio)
	writeGauge("fdguard_fd_external", "Sampled descriptors not owned by managed traffic.", gs.ExternalFDs)
	writeGauge("fdguard_active_connections", "Accepted or reserved governed connections.", gs.ActiveConns)
	writeGauge("fdguard_max_connections", "Connection budget derived from descriptor headroom.", gs.MaxConnections)
	writeGauge("fdguard_handles_in_use", "Open file leases currently owned by callers.", gs.HandlesInUse)
	writeGauge("fdguard_open_reservations", "File opens that have reserved a descriptor but not completed.", gs.Opening)
	writeGauge("fdguard_high_reserve", "Descriptor headroom reserved for healthy requests.", gs.HighReserve)
	fmt.Fprintf(&b, "# HELP fdguard_admission_waiting Requests waiting for admission by priority.\n")
	fmt.Fprintf(&b, "# TYPE fdguard_admission_waiting gauge\n")
	fmt.Fprintf(&b, "fdguard_admission_waiting{priority=\"high\"} %d\n", gs.WaitingHigh)
	fmt.Fprintf(&b, "fdguard_admission_waiting{priority=\"low\"} %d\n", gs.WaitingLow)

	fmt.Fprintf(&b, "# HELP fdguard_file_opens_total Successful managed file opens by priority.\n")
	fmt.Fprintf(&b, "# TYPE fdguard_file_opens_total counter\n")
	fmt.Fprintf(&b, "fdguard_file_opens_total{priority=\"high\"} %d\n", gs.HighOpens)
	fmt.Fprintf(&b, "fdguard_file_opens_total{priority=\"low\"} %d\n", gs.LowOpens)
	fmt.Fprintf(&b, "# HELP fdguard_admission_failures_total Admission failures by priority.\n")
	fmt.Fprintf(&b, "# TYPE fdguard_admission_failures_total counter\n")
	fmt.Fprintf(&b, "fdguard_admission_failures_total{priority=\"high\"} %d\n", gs.HighFailures)
	fmt.Fprintf(&b, "fdguard_admission_failures_total{priority=\"low\"} %d\n", gs.LowFailures)
	writeCounter("fdguard_low_priority_deferred_total", "Low-priority opens deferred at their wait deadline.", gs.LowDeferred)
	writeCounter("fdguard_healthy_open_attempts_total", "Healthy request file-open attempts.", snapshot.HealthyAttempts)
	writeCounter("fdguard_healthy_open_failures_total", "Healthy request file-open failures.", snapshot.HealthyOpenFailures)
	writeCounter("fdguard_low_priority_http_deferred_total", "Low-priority HTTP requests deferred.", snapshot.LowDeferred)
	writeCounter("fdguard_low_priority_open_failures_total", "Low-priority open failures other than deferral.", snapshot.LowOpenFailures)

	writeGauge("fdguard_healthy_open_failure_ratio", "Healthy request open failure ratio.", snapshot.HealthyOpenFailureRatio)
	writeGauge("fdguard_healthy_request_p99_millis", "Healthy request p99 latency in milliseconds.", snapshot.HealthyP99Millis)
	writeGauge("fdguard_healthy_request_max_millis", "Longest healthy request latency in milliseconds.", snapshot.LongestHealthyMillis)
	writeGauge("fdguard_slo_healthy_open_failure_ratio_target", "Healthy open failure SLO target.", 0.0001)
	writeGauge("fdguard_slo_healthy_p99_millis_target", "Healthy p99 latency SLO target in milliseconds.", 120)
	writeGauge("fdguard_slo_fd_peak_ratio_target", "File descriptor peak SLO target.", 1.2)
	writeGauge("fdguard_slo_healthy_open_failure_ok", "Whether the healthy open failure SLO is met.", boolFloat(snapshot.HealthyOpenFailureRatio < 0.0001))
	writeGauge("fdguard_slo_healthy_p99_ok", "Whether the healthy p99 latency SLO is met.", boolFloat(snapshot.HealthyP99Millis <= 120))
	writeGauge("fdguard_slo_fd_peak_ok", "Whether the descriptor peak SLO is met.", boolFloat(gs.PeakRatio <= 1.2))

	fmt.Fprintf(&b, "# HELP fdguard_healthy_request_duration_seconds Healthy request latency.\n")
	fmt.Fprintf(&b, "# TYPE fdguard_healthy_request_duration_seconds histogram\n")
	var cumulative uint64
	for i := 0; i < len(latencyBoundsMS); i++ {
		cumulative += buckets[i]
		fmt.Fprintf(&b, "fdguard_healthy_request_duration_seconds_bucket{le=\"%g\"} %d\n",
			latencyBoundsMS[i]/1000, cumulative)
	}
	cumulative += buckets[len(latencyBoundsMS)]
	fmt.Fprintf(&b, "fdguard_healthy_request_duration_seconds_bucket{le=\"+Inf\"} %d\n", cumulative)
	fmt.Fprintf(&b, "fdguard_healthy_request_duration_seconds_sum %g\n", sum)
	fmt.Fprintf(&b, "fdguard_healthy_request_duration_seconds_count %d\n", cumulative)
	return b.String()
}

func boolFloat(value bool) float64 {
	if value {
		return 1
	}
	return 0
}
