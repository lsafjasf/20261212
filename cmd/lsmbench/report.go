package main

import (
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"sort"
	"time"
)

type latencyReport struct {
	Count       int     `json:"count"`
	P50Millis   float64 `json:"p50_ms"`
	P95Millis   float64 `json:"p95_ms"`
	P99Millis   float64 `json:"p99_ms"`
	MaxMillis   float64 `json:"max_ms"`
	P99BudgetMS float64 `json:"p99_budget_ms"`
	Pass        bool    `json:"pass"`
}

type ingestReport struct {
	Keys                 int     `json:"keys"`
	LogicalBytes         int64   `json:"logical_bytes"`
	SegmentBytes         int64   `json:"segment_bytes"`
	ElapsedSeconds       float64 `json:"elapsed_seconds"`
	KeysPerSecond        float64 `json:"keys_per_second"`
	ProjectedBillionMin  float64 `json:"projected_one_billion_minutes"`
	TargetBillionMinutes float64 `json:"target_one_billion_minutes"`
	Meets40Min           bool    `json:"meets_one_billion_40min"`
}

type compactionReport struct {
	Keys                   int     `json:"keys"`
	InputBytes             int64   `json:"input_bytes"`
	BaselineSeconds        float64 `json:"baseline_seconds"`
	BaselineKeysPerSecond  float64 `json:"baseline_keys_per_second"`
	ContendedSeconds       float64 `json:"contended_seconds"`
	ContendedKeysPerSecond float64 `json:"contended_keys_per_second"`
	ThroughputRatio        float64 `json:"throughput_ratio"`
	DegradationPercent     float64 `json:"degradation_percent"`
	MaxAllowedDropPercent  float64 `json:"max_allowed_drop_percent"`
	Pass                   bool    `json:"pass"`
}

type spaceReport struct {
	ImportLogicalBytes int64   `json:"import_logical_bytes"`
	PeakExtraBytes     int64   `json:"peak_extra_bytes"`
	PeakStagingBytes   int64   `json:"peak_staging_bytes"`
	ExtraRatio         float64 `json:"extra_ratio"`
	StagingRatio       float64 `json:"staging_ratio"`
	MaxExtraRatio      float64 `json:"max_extra_ratio"`
	Pass               bool    `json:"pass"`
}

type verificationReport struct {
	ExpectedUniqueKeys int  `json:"expected_unique_keys"`
	ObservedLiveKeys   int  `json:"observed_live_keys"`
	Mismatches         int  `json:"value_mismatches"`
	Pass               bool `json:"pass"`
}

type report struct {
	UID          string             `json:"uid"`
	GeneratedAt  time.Time          `json:"generated_at"`
	GoVersion    string             `json:"go_version"`
	OS           string             `json:"os"`
	Arch         string             `json:"arch"`
	Hostname     string             `json:"hostname,omitempty"`
	Params       map[string]any     `json:"params"`
	Ingest       ingestReport       `json:"ingest"`
	WriteLatency latencyReport      `json:"write_latency"`
	Compaction   compactionReport   `json:"compaction"`
	Space        spaceReport        `json:"space"`
	Verification verificationReport `json:"verification"`
	Pass         bool               `json:"pass"`
	Notes        []string           `json:"notes,omitempty"`
}

func percentileDurations(samples []time.Duration, q float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * q)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func newLatencyReport(samples []time.Duration, budget time.Duration) latencyReport {
	p99 := percentileDurations(samples, 0.99)
	max := percentileDurations(samples, 1.0)
	return latencyReport{
		Count:       len(samples),
		P50Millis:   float64(percentileDurations(samples, 0.5).Nanoseconds()) / 1e6,
		P95Millis:   float64(percentileDurations(samples, 0.95).Nanoseconds()) / 1e6,
		P99Millis:   float64(p99.Nanoseconds()) / 1e6,
		MaxMillis:   float64(max.Nanoseconds()) / 1e6,
		P99BudgetMS: float64(budget.Milliseconds()),
		Pass:        p99 <= budget,
	}
}

func writeJSON(path string, value any) error {
	if path == "" {
		return nil
	}
	if dir := dirOf(path); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	if err := enc.Encode(value); err != nil {
		return err
	}
	return nil
}

func dirOf(path string) string {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '/' {
			if i == 0 {
				return "/"
			}
			return path[:i]
		}
	}
	return "."
}

func printSummary(r report) {
	fmt.Printf("ingest: keys=%d rate=%.0f keys/s projected 1e9=%.1f min pass=%v\n",
		r.Ingest.Keys, r.Ingest.KeysPerSecond, r.Ingest.ProjectedBillionMin, r.Ingest.Meets40Min)
	fmt.Printf("write p99: %.3f ms budget=%.0f ms pass=%v samples=%d\n",
		r.WriteLatency.P99Millis, r.WriteLatency.P99BudgetMS, r.WriteLatency.Pass, r.WriteLatency.Count)
	fmt.Printf("compaction ratio: %.4f drop=%.2f%% budget<=25%% pass=%v\n",
		r.Compaction.ThroughputRatio, r.Compaction.DegradationPercent, r.Compaction.Pass)
	fmt.Printf("temp extra ratio: %.4f%% budget<=12%% pass=%v peak_extra=%d peak_staging=%d\n",
		r.Space.ExtraRatio*100, r.Space.Pass, r.Space.PeakExtraBytes, r.Space.PeakStagingBytes)
	fmt.Printf("verification: expected=%d observed=%d mismatches=%d pass=%v\n",
		r.Verification.ExpectedUniqueKeys, r.Verification.ObservedLiveKeys, r.Verification.Mismatches, r.Verification.Pass)
	fmt.Printf("RESULT: %s\n", map[bool]string{true: "PASS", false: "FAIL"}[r.Pass])
	fmt.Printf("go=%s os=%s/%s\n", runtime.Version(), runtime.GOOS, runtime.GOARCH)
}
