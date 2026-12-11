package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"time"

	"retention-shadow/internal/retention"
	"retention-shadow/internal/shadow"
)

const (
	policyVersion = "simulated-retention-v2"
	ttlSeconds    = int64(7_776_000) // 90 days
	// Watermark is fixed at 2026-12-12T00:00:00Z so every run is
	// reproducible byte-for-byte.
	watermarkUnixNano = int64(1_797_033_600) * 1_000_000_000
)

// outputDocument mirrors the artifact schema consumed by verification.
type outputDocument struct {
	Mode              shadow.Mode         `json:"mode"`
	GOMAXPROCS        int                 `json:"gomaxprocs"`
	Window            retention.Window    `json:"window"`
	Shadow            *shadow.StageResult `json:"shadow,omitempty"`
	Verify            *shadow.StageResult `json:"verify,omitempty"`
	Apply             *shadow.StageResult `json:"apply,omitempty"`
	Consistent        bool                `json:"consistent"`
	CapacityTargetMet bool                `json:"capacity_target_met"`
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "retentionctl:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("retentionctl", flag.ContinueOnError)
	if len(args) > 0 && args[0] == "simulate" {
		args = args[1:]
	}
	count := fs.Int64("count", 0, "number of messages in the window")
	modeFlag := fs.String("mode", "shadow", "shadow|verify|apply|all")
	maxProcs := fs.Int("gomaxprocs", runtime.GOMAXPROCS(0), "limit OS threads used by Go")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *count <= 0 {
		return fmt.Errorf("-count must be positive, got %d", *count)
	}
	runtime.GOMAXPROCS(*maxProcs)

	mode := shadow.Mode(*modeFlag)
	window := retention.Window{
		ID:                fmt.Sprintf("sim-17-%d", *count),
		StartSequence:     1,
		EndSequence:       *count + 1,
		WatermarkUnixNano: watermarkUnixNano,
	}
	policy := retention.NewPolicy(policyVersion, ttlSeconds)
	planDir, err := os.MkdirTemp("", "retention-plan-*")
	if err != nil {
		return err
	}

	cfg := shadow.Config{
		Window:   window,
		Policy:   policy,
		PlanDir:  planDir,
		PlanName: "window.plan",
		Mode:     mode,
	}
	engine := shadow.NewEngine(cfg)
	sink := &shadow.RecordingSink{}

	started := time.Now()
	results, err := engine.Run(sink)
	if err != nil {
		return err
	}

	doc := outputDocument{
		Mode:       mode,
		GOMAXPROCS: *maxProcs,
		Window:     window,
	}
	if sr, ok := results[shadow.ModeShadow]; ok {
		doc.Shadow = sr
	}
	if vr, ok := results[shadow.ModeVerify]; ok {
		doc.Verify = vr
	}
	if ar, ok := results[shadow.ModeApply]; ok {
		doc.Apply = ar
	}
	doc.Consistent = computeConsistent(results)
	doc.CapacityTargetMet = capacityMet(results, started)

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(doc)
}

func computeConsistent(results map[shadow.Mode]*shadow.StageResult) bool {
	base, ok := results[shadow.ModeShadow]
	if !ok {
		return true
	}
	for _, mode := range []shadow.Mode{shadow.ModeVerify, shadow.ModeApply} {
		r, ok := results[mode]
		if !ok {
			continue
		}
		if r.Report.SourceDigest != base.Report.SourceDigest ||
			r.Report.DecisionDigest != base.Report.DecisionDigest ||
			r.Report.PlanDigest != base.Report.PlanDigest ||
			r.Report.DeleteCount != base.Report.DeleteCount ||
			r.Report.KeepCount != base.Report.KeepCount {
			return false
		}
	}
	return true
}

func capacityMet(results map[shadow.Mode]*shadow.StageResult, started time.Time) bool {
	const (
		deadline    = 30 * time.Minute
		maxCPUCores = 2.0
		maxExtraMem = int64(256 << 20)
	)
	if time.Since(started) > deadline {
		return false
	}
	for _, r := range results {
		if r.Resources.CPUCores > maxCPUCores {
			return false
		}
		if r.Resources.ExtraMemoryBytes > maxExtraMem {
			return false
		}
	}
	return true
}
