package main

import (
	"encoding/json"
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"
)

const latencyLimitMS = 45.0
const throughputFloor = 0.78

type Config struct {
	Dir               string `json:"dir"`
	SetupUpdates      int    `json:"setup_updates"`
	ConcurrentUpdates int    `json:"concurrent_updates"`
	HotUpdates        int    `json:"hot_updates"`
	Keys              int    `json:"keys"`
	ReadSamples       int    `json:"read_samples"`
	Readers           int    `json:"readers"`
	Writers           int    `json:"writers"`
	WriteUpdates      int    `json:"write_updates"`
	WriteRounds       int    `json:"write_rounds"`
	SegmentMaxRecords int    `json:"segment_max_records"`
	CompactThreshold  int    `json:"compact_threshold"`
	MemoryLimitMB     int    `json:"memory_limit_mb"`
}

type Environment struct {
	GoOS      string `json:"goos"`
	GoArch    string `json:"goarch"`
	GoVersion string `json:"go_version"`
	CPUs      int    `json:"cpus"`
}

type Correctness struct {
	SetupUpdates           int  `json:"setup_updates"`
	RestartMatchAfterSetup bool `json:"restart_match_after_setup"`
	FinalRestartMatch      bool `json:"final_restart_match"`
	FinalMapMatch          bool `json:"final_map_match"`
	ConcurrentHotSamples   int  `json:"concurrent_hot_samples"`
	ZeroHotReads           int  `json:"zero_hot_reads"`
	RegressionHotReads     int  `json:"regression_hot_reads"`
	OutOfRangeHotReads     int  `json:"out_of_range_hot_reads"`
	CompactionCount        int  `json:"compaction_count"`
	FragmentCount          int  `json:"fragment_count"`
}

type LatencyReport struct {
	Count    int     `json:"count"`
	MedianMS float64 `json:"median_ms"`
	P95MS    float64 `json:"p95_ms"`
	P99MS    float64 `json:"p99_ms"`
	MaxMS    float64 `json:"max_ms"`
	LimitMS  float64 `json:"limit_ms"`
	Pass     bool    `json:"pass"`
}

type ThroughputRound struct {
	BaselineOpsPerSec float64 `json:"baseline_ops_per_sec"`
	FeatureOpsPerSec  float64 `json:"feature_ops_per_sec"`
	Ratio             float64 `json:"ratio"`
}

type ThroughputReport struct {
	Rounds                  []ThroughputRound `json:"rounds"`
	BaselineMedianOpsPerSec float64           `json:"baseline_median_ops_per_sec"`
	FeatureMedianOpsPerSec  float64           `json:"feature_median_ops_per_sec"`
	Ratio                   float64           `json:"ratio"`
	MinimumRatio            float64           `json:"minimum_ratio"`
	Pass                    bool              `json:"pass"`
}

type MemoryReport struct {
	PeakRSSMB float64 `json:"peak_rss_mb"`
	LimitMB   int     `json:"limit_mb"`
	Pass      bool    `json:"pass"`
}

type Check struct {
	Name   string `json:"name"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail"`
}

type Report struct {
	GeneratedAt     string           `json:"generated_at"`
	DurationMS      int64            `json:"duration_ms"`
	Config          Config           `json:"config"`
	Environment     Environment      `json:"environment"`
	Correctness     Correctness      `json:"correctness"`
	ReadLatency     LatencyReport    `json:"read_latency"`
	WriteThroughput ThroughputReport `json:"write_throughput"`
	Memory          MemoryReport     `json:"memory"`
	Checks          []Check          `json:"checks"`
	Pass            bool             `json:"pass"`
}

func latencyStatistics(samples []time.Duration) LatencyReport {
	if len(samples) == 0 {
		return LatencyReport{LimitMS: latencyLimitMS}
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	median := percentileDuration(sorted, 0.50)
	p95 := percentileDuration(sorted, 0.95)
	p99 := percentileDuration(sorted, 0.99)
	maximum := sorted[len(sorted)-1]
	report := LatencyReport{
		Count:    len(samples),
		MedianMS: durationMS(median),
		P95MS:    durationMS(p95),
		P99MS:    durationMS(p99),
		MaxMS:    durationMS(maximum),
		LimitMS:  latencyLimitMS,
		Pass:     durationMS(median) <= latencyLimitMS,
	}
	return report
}

func percentileDuration(sorted []time.Duration, percentile float64) time.Duration {
	n := len(sorted)
	if n == 1 {
		return sorted[0]
	}
	if percentile == 0.50 && n%2 == 0 {
		return (sorted[n/2-1] + sorted[n/2]) / 2
	}
	index := int(math.Ceil(percentile*float64(n))) - 1
	if index < 0 {
		index = 0
	}
	if index >= n {
		index = n - 1
	}
	return sorted[index]
}

func durationMS(duration time.Duration) float64 {
	return float64(duration.Nanoseconds()) / 1_000_000.0
}

func medianFloat(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]float64(nil), values...)
	sort.Float64s(sorted)
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func peakRSSMB() float64 {
	data, err := os.ReadFile("/proc/self/status")
	if err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "VmHWM:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					kB, parseErr := strconv.ParseFloat(fields[1], 64)
					if parseErr == nil {
						return kB / 1024.0
					}
				}
			}
		}
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	return float64(memory.Sys) / (1024 * 1024)
}

func writeReportJSON(path string, report Report) error {
	if path == "" {
		return nil
	}
	if dir := strings.TrimSpace(path); dir != "" {
		if slash := strings.LastIndex(dir, "/"); slash >= 0 {
			if err := os.MkdirAll(dir[:slash], 0o755); err != nil {
				return err
			}
		}
	}
	data, err := json.MarshalIndent(report, "", "    ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}
