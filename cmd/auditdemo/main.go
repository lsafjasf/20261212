// Command auditdemo runs an end-to-end verification of the runtime audit
// policy switch against the service SLOs:
//
//   - one request is pinned to exactly one policy version
//   - zero missed / zero wrong audit records
//   - every switch completes within 2s
//   - error request rate below 0.05%
//   - per-request audit overhead keeps p99 under 150ms
package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"

	"audit-switch/audit"
)

type config struct {
	requests  int
	workers   int
	switches  int
	sloP99    time.Duration
	sloSwitch time.Duration
	sloErrPPM int64 // errors per million, 0.05% == 500 ppm
	cpuCheck  bool
}

func main() {
	cfg := config{}
	flag.IntVar(&cfg.requests, "requests", 2_000_000, "total audit requests")
	flag.IntVar(&cfg.workers, "workers", runtime.NumCPU(), "concurrent workers")
	flag.IntVar(&cfg.switches, "switches", 200, "policy switches during the run")
	flag.DurationVar(&cfg.sloP99, "p99", 150*time.Millisecond, "p99 latency SLO")
	flag.DurationVar(&cfg.sloSwitch, "switch-slo", 2*time.Second, "switch latency SLO")
	flag.Int64Var(&cfg.sloErrPPM, "err-ppm", 500, "error rate SLO in parts per million (500 = 0.05%)")
	flag.BoolVar(&cfg.cpuCheck, "cpu-check", false, "also run the marginal CPU overhead comparison")
	flag.Parse()

	if err := run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "SLO VERIFICATION FAILED: %v\n", err)
		os.Exit(1)
	}
	if cfg.cpuCheck {
		if err := MeasureCPUOverhead(cfg.workers, cfg.requests/cfg.workers); err != nil {
			fmt.Fprintf(os.Stderr, "CPU CHECK FAILED: %v\n", err)
			os.Exit(1)
		}
	}
}

// policyFor builds a deterministic full-record policy for the given version.
func policyFor(version int64) *audit.Policy {
	return &audit.Policy{
		Version:   version,
		Revision:  fmt.Sprintf("rev-%d", version),
		UpdatedAt: time.Now(),
		Rules: []audit.Rule{{
			ID:       fmt.Sprintf("rule-v%d", version),
			Paths:    []string{"/api/*"},
			Level:    audit.LevelInfo,
			Sampling: 1.0,
		}},
	}
}

// verifyingSink records events and independently checks every one against
// the version it claims, so the demo never trusts the engine's own counters
// for the zero-miss / zero-wrong verification.
type verifyingSink struct {
	mu     sync.Mutex
	byRule map[string]int64
	total  int64
	failed int64
}

func newVerifyingSink() *verifyingSink {
	return &verifyingSink{byRule: make(map[string]int64)}
}

func (s *verifyingSink) Write(ev audit.Event) error {
	wantRule := fmt.Sprintf("rule-v%d", ev.PolicyVersion)
	s.mu.Lock()
	s.total++
	if ev.RuleID != wantRule {
		s.failed++
	} else {
		s.byRule[ev.RuleID]++
	}
	s.mu.Unlock()
	return nil
}
