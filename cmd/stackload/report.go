package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"stackbudget/internal/service"
)

type checkConfig struct {
	minSuccess float64
	maxP99     time.Duration
	maxStack   int64
	maxRSS     int64
}

type WorkloadSummary struct {
	Connections int     `json:"connections"`
	Requests    int     `json:"requests"`
	Priority    string  `json:"priority"`
	Class       string  `json:"class"`
	WorkUS      uint16  `json:"work_us"`
	Depth       int     `json:"depth"`
	Timeout     string  `json:"timeout"`
	ElapsedSec  float64 `json:"elapsed_seconds"`
}

type Limits struct {
	MinSuccess    float64 `json:"min_success"`
	MaxP99MS      float64 `json:"max_p99_ms"`
	MaxStackBytes int64   `json:"max_stack_bytes"`
	MaxRSSBytes   int64   `json:"max_rss_bytes"`
}

type BenchmarkReport struct {
	GeneratedAt   time.Time         `json:"generated_at"`
	Workload      WorkloadSummary   `json:"workload"`
	Limits        Limits            `json:"limits"`
	Attempted     int               `json:"attempted"`
	Succeeded     int               `json:"succeeded"`
	Failed        int               `json:"failed"`
	SuccessRate   float64           `json:"success_rate"`
	Latency       LatencySummary    `json:"latency"`
	ServerLatency LatencySummary    `json:"server_latency"`
	Statuses      map[string]uint64 `json:"statuses"`
	Server        service.Stats     `json:"server"`
	LoadErrors    []string          `json:"load_errors,omitempty"`
	Failures      []string          `json:"failures,omitempty"`
	Passed        bool              `json:"passed"`
}

func buildReport(
	cfg LoadConfig,
	outcomes []Outcome,
	loadErrors []string,
	stats service.Stats,
	statsErr error,
	elapsed time.Duration,
	checks checkConfig,
) BenchmarkReport {
	agg := aggregate(outcomes)
	report := BenchmarkReport{
		GeneratedAt: time.Now().UTC(),
		Workload: WorkloadSummary{
			Connections: cfg.Connections,
			Requests:    cfg.Requests,
			Priority:    cfg.Priority.String(),
			Class:       cfg.Class.String(),
			WorkUS:      cfg.WorkUS,
			Depth:       cfg.Depth,
			Timeout:     cfg.Timeout.String(),
			ElapsedSec:  elapsed.Seconds(),
		},
		Limits: Limits{
			MinSuccess:    checks.minSuccess,
			MaxP99MS:      nanosToMS(int64(checks.maxP99)),
			MaxStackBytes: checks.maxStack,
			MaxRSSBytes:   checks.maxRSS,
		},
		Attempted:     agg.Attempted,
		Succeeded:     agg.Succeeded,
		Failed:        agg.Failed,
		SuccessRate:   agg.SuccessRate,
		Latency:       agg.Latency,
		ServerLatency: agg.ServerLatency,
		Statuses:      agg.Statuses,
		Server:        stats,
		LoadErrors:    loadErrors,
		Passed:        true,
	}
	if agg.SuccessRate < checks.minSuccess {
		report.Failures = append(report.Failures,
			fmt.Sprintf("success %.6f below %.6f", agg.SuccessRate, checks.minSuccess))
	}
	if agg.Succeeded == 0 || agg.Latency.P99MS > nanosToMS(int64(checks.maxP99)) {
		report.Failures = append(report.Failures,
			fmt.Sprintf("p99 %.3fms above %.3fms", agg.Latency.P99MS, nanosToMS(int64(checks.maxP99))))
	}
	if statsErr != nil {
		report.Failures = append(report.Failures, "metrics unavailable: "+statsErr.Error())
	} else {
		if checks.maxStack > 0 && stats.Memory.PeakStackInuseBytes > uint64(checks.maxStack) {
			report.Failures = append(report.Failures,
				fmt.Sprintf("peak stack %d exceeds %d", stats.Memory.PeakStackInuseBytes, checks.maxStack))
		}
		if checks.maxRSS > 0 && stats.Memory.PeakRSSBytes > uint64(checks.maxRSS) {
			report.Failures = append(report.Failures,
				fmt.Sprintf("peak RSS %d exceeds %d", stats.Memory.PeakRSSBytes, checks.maxRSS))
		}
	}
	report.Passed = len(report.Failures) == 0
	return report
}

func fetchStats(control string, timeout time.Duration) (service.Stats, error) {
	var out service.Stats
	if strings.TrimSpace(control) == "" {
		return out, fmt.Errorf("control address is empty")
	}
	base := control
	if !strings.HasPrefix(base, "http://") && !strings.HasPrefix(base, "https://") {
		base = "http://" + base
	}
	client := &http.Client{Timeout: timeout}
	resp, err := client.Get(strings.TrimRight(base, "/") + "/metrics")
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return out, fmt.Errorf("status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return out, err
	}
	return out, nil
}

func writeReport(path string, report BenchmarkReport) error {
	if path == "" {
		return nil
	}
	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, data, 0o644)
}
