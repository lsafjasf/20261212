package sim

import (
	"time"

	"longconn-gateway/gateway"
)

// ServiceBand is a deterministic uniform duration range.
type ServiceBand struct {
	Min time.Duration
	Max time.Duration
}

// Config describes the complete acceptance workload.
type Config struct {
	Duration             time.Duration
	Seed                 uint64
	Handshake            gateway.Config
	InitialMode          gateway.Mode
	ModeSwitchAt         time.Duration
	HealthyRates         map[gateway.Tier]float64
	HealthyService       map[gateway.Tier]ServiceBand
	SlowStart            time.Duration
	SlowEnd              time.Duration
	SlowRate             float64
	SlowService          ServiceBand
	PushWorkers          int
	PushQueue            int
	PushRate             float64
	PushService          ServiceBand
	ExistingSessions     int
	HealthySuccessTarget float64
	HealthyP99Target     time.Duration
	LowWaitTarget        time.Duration
}

// DefaultConfig is a mixed workload with sustained slow low-tier handshakes
// beginning while interactive traffic and server push are already active.
func DefaultConfig() Config {
	handshake := gateway.DefaultConfig()
	handshake.Mode = gateway.ModeFixed
	return Config{
		Duration:     12 * time.Second,
		Seed:         0x9e3779b97f4a7c15,
		Handshake:    handshake,
		InitialMode:  gateway.ModeFixed,
		ModeSwitchAt: 3 * time.Second,
		HealthyRates: map[gateway.Tier]float64{
			gateway.TierPremium:  600,
			gateway.TierStandard: 900,
		},
		HealthyService: map[gateway.Tier]ServiceBand{
			gateway.TierPremium:  {Min: 25 * time.Millisecond, Max: 45 * time.Millisecond},
			gateway.TierStandard: {Min: 40 * time.Millisecond, Max: 70 * time.Millisecond},
		},
		SlowStart:            3 * time.Second,
		SlowEnd:              9 * time.Second,
		SlowRate:             5000,
		SlowService:          ServiceBand{Min: 800 * time.Millisecond, Max: 1100 * time.Millisecond},
		PushWorkers:          64,
		PushQueue:            16384,
		PushRate:             8000,
		PushService:          ServiceBand{Min: 3 * time.Millisecond, Max: 8 * time.Millisecond},
		ExistingSessions:     100000,
		HealthySuccessTarget: 0.9995,
		HealthyP99Target:     120 * time.Millisecond,
		LowWaitTarget:        2 * time.Second,
	}
}

// LatencyMetrics summarizes a request cohort.
type LatencyMetrics struct {
	Offered        uint64  `json:"offered"`
	Succeeded      uint64  `json:"succeeded"`
	TimedOut       uint64  `json:"timed_out"`
	MemoryRejected uint64  `json:"memory_rejected"`
	SuccessRate    float64 `json:"success_rate"`
	P50MS          float64 `json:"p50_ms"`
	P99MS          float64 `json:"p99_ms"`
	MaxMS          float64 `json:"max_ms"`
}

// LowTierMetrics records the two-second queue allowance.
type LowTierMetrics struct {
	Offered     uint64  `json:"offered"`
	Admitted    uint64  `json:"admitted"`
	TimedOut    uint64  `json:"timed_out"`
	MaxWaitMS   float64 `json:"max_wait_ms"`
	WaitLimitMS float64 `json:"wait_limit_ms"`
}

// BufferMetrics proves the hard memory ceiling.
type BufferMetrics struct {
	LimitBytes int64   `json:"limit_bytes"`
	PeakBytes  int64   `json:"peak_bytes"`
	PeakMB     float64 `json:"peak_mb"`
	LimitMB    float64 `json:"limit_mb"`
}

// QuotaMetrics demonstrates that tier quotas moved at runtime.
type QuotaMetrics struct {
	Samples      int  `json:"samples"`
	ModeSwitched bool `json:"mode_switched"`
	LowMin       int  `json:"low_min"`
	LowMax       int  `json:"low_max"`
	PremiumMin   int  `json:"premium_min"`
	PremiumMax   int  `json:"premium_max"`
	StandardMin  int  `json:"standard_min"`
	StandardMax  int  `json:"standard_max"`
}

// ExistingSessionMetrics proves admission never closed a live session.
type ExistingSessionMetrics struct {
	Opened            int `json:"opened"`
	ClosedByAdmission int `json:"closed_by_admission"`
	Remaining         int `json:"remaining"`
}

// PushMetrics reports the independent server-push lane.
type PushMetrics struct {
	Offered     uint64  `json:"offered"`
	Delivered   uint64  `json:"delivered"`
	Failed      uint64  `json:"failed"`
	SuccessRate float64 `json:"success_rate"`
	P99MS       float64 `json:"p99_ms"`
}

// Metrics is the machine-readable acceptance result.
type Metrics struct {
	Healthy          LatencyMetrics         `json:"healthy_handshakes"`
	LowTier          LowTierMetrics         `json:"low_tier"`
	Buffer           BufferMetrics          `json:"handshake_buffer"`
	Quotas           QuotaMetrics           `json:"runtime_quotas"`
	ExistingSessions ExistingSessionMetrics `json:"existing_sessions"`
	Push             PushMetrics            `json:"server_push"`
}

// Targets records the thresholds evaluated by the verifier.
type Targets struct {
	HealthySuccessRate   float64 `json:"healthy_success_rate"`
	HealthyP99MS         float64 `json:"healthy_p99_ms"`
	HandshakeBufferBytes int64   `json:"handshake_buffer_bytes"`
	LowWaitMS            float64 `json:"low_tier_wait_ms"`
	PushSuccessRate      float64 `json:"push_success_rate"`
}

// Report is emitted by the verifier and checked in CI.
type Report struct {
	Scenario string          `json:"scenario"`
	Targets  Targets         `json:"targets"`
	Metrics  Metrics         `json:"metrics"`
	Checks   map[string]bool `json:"checks"`
	Pass     bool            `json:"pass"`
}

func (r *Report) evaluate() {
	r.Checks = map[string]bool{
		"healthy_success_rate": r.Metrics.Healthy.SuccessRate >= r.Targets.HealthySuccessRate,
		"healthy_p99":          r.Metrics.Healthy.P99MS <= r.Targets.HealthyP99MS,
		"handshake_buffer":     r.Metrics.Buffer.PeakBytes <= r.Targets.HandshakeBufferBytes,
		"low_tier_wait":        r.Metrics.LowTier.MaxWaitMS <= r.Targets.LowWaitMS+0.001,
		"existing_sessions":    r.Metrics.ExistingSessions.ClosedByAdmission == 0,
		"server_push":          r.Metrics.Push.Delivered > 0 && r.Metrics.Push.SuccessRate >= r.Targets.PushSuccessRate,
		"runtime_rebalance":    r.Metrics.Quotas.ModeSwitched && r.Metrics.Quotas.LowMax > r.Metrics.Quotas.LowMin,
	}
	r.Pass = true
	for _, ok := range r.Checks {
		if !ok {
			r.Pass = false
			break
		}
	}
}
