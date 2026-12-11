package harness

import (
	"time"
)

const (
	// P99Limit is the acceptance ceiling for online small-read latency.
	P99Limit = 75 * time.Millisecond
	// RSSLimit is the acceptance ceiling for peak resident memory.
	RSSLimit = int64(384 << 20)
	// ThroughputFloorPct is the minimum fallback throughput vs baseline.
	ThroughputFloorPct = 65.0

	onlineReadSize = int64(4 << 10)
	onlineClients  = 32
	onlineRequests = 4000
	scanChunk      = int64(1 << 20)
)

// Options controls the acceptance run.
type Options struct {
	VolumeSize int64
}

// Phase captures one scan throughput measurement.
type Phase struct {
	Name           string  `json:"name"`
	ElapsedMS      float64 `json:"elapsed_ms"`
	SimulatedIOMS  float64 `json:"simulated_io_ms"`
	BytesPerSecond float64 `json:"bytes_per_second"`
	PhysicalBytes  uint64  `json:"physical_bytes"`
	ExpectedBytes  int64   `json:"expected_bytes"`
}

// Result is the full acceptance report.
type Result struct {
	OnlineRequests     int             `json:"online_requests"`
	OnlineFailures     int64           `json:"online_failures"`
	OnlineP50MS        float64         `json:"online_p50_ms"`
	OnlineP99MS        float64         `json:"online_p99_ms"`
	ScanChunks         int             `json:"scan_chunks"`
	ScanFailures       int64           `json:"scan_failures"`
	ContentMismatches  int64           `json:"content_mismatches"`
	FallbackSwitched   bool            `json:"fallback_switched"`
	UnsupportedEvents  int64           `json:"unsupported_alignment_events"`
	DuplicateRereads   uint64          `json:"duplicate_rereads"`
	RSSPeakBytes       int64           `json:"rss_peak_bytes"`
	Baseline           Phase           `json:"baseline"`
	Fallback           Phase           `json:"fallback_scan"`
	ThroughputPct      float64         `json:"throughput_pct_of_baseline"`
	LegitimateScanRate float64         `json:"legitimate_scan_completion_pct"`
	Checks             map[string]bool `json:"checks"`
	Pass               bool            `json:"pass"`
}
