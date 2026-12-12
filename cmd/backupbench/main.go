package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime"
	"time"
)

type gateReport struct {
	GeneratedAt string          `json:"generated_at"`
	GoVersion   string          `json:"go_version"`
	NumCPU      int             `json:"num_cpu"`
	Hostname    string          `json:"hostname,omitempty"`
	Config      configReport    `json:"config"`
	Result      *workloadResult `json:"result"`
	Projection  projection      `json:"projection"`
	Gates       map[string]bool `json:"gates"`
	Pass        bool            `json:"pass"`
}

type configReport struct {
	Keys           int     `json:"keys"`
	KeyBytes       int     `json:"key_bytes"`
	ValueBytes     int     `json:"value_bytes"`
	Writers        int     `json:"writers"`
	Writes         int     `json:"writes"`
	DeleteFraction float64 `json:"delete_fraction"`
	Backups        int     `json:"backups"`
	CompactEveryMS int     `json:"compact_every_ms"`
	P99LimitMS     float64 `json:"p99_limit_ms"`
	SpaceLimit     float64 `json:"space_limit"`
	BillionLimitS  float64 `json:"billion_limit_seconds"`
}

type projection struct {
	SteadyKeysPerSecond            float64 `json:"steady_export_keys_per_second"`
	SteadyProjectedBillionSec      float64 `json:"steady_projected_billion_seconds"`
	SteadyProjectedBillionMin      float64 `json:"steady_projected_billion_minutes"`
	InterleavedWorstKeysPerSecond  float64 `json:"interleaved_worst_backup_keys_per_second"`
	InterleavedProjectedBillionSec float64 `json:"interleaved_projected_billion_seconds"`
	ProjectedBillionSec            float64 `json:"projected_billion_seconds"`
	ProjectedBillionMin            float64 `json:"projected_billion_minutes"`
	LimitSeconds                   float64 `json:"limit_seconds"`
	ScaleNote                      string  `json:"scale_note"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "backupbench:", err)
		os.Exit(1)
	}
}

func run() error {
	keys := flag.Int("keys", 200000, "seed key count")
	keyBytes := flag.Int("key-bytes", 16, "fixed key width (must be >= 10)")
	valueBytes := flag.Int("value-bytes", 128, "value payload size")
	writers := flag.Int("writers", 8, "foreground writer goroutines")
	writes := flag.Int("writes", 400000, "total mutation operations across writers")
	deleteFraction := flag.Float64("delete-fraction", 0.25, "fraction of mutations that are deletes")
	backups := flag.Int("backups", 2, "consistent backups taken during the workload")
	compactEvery := flag.Duration("compact-every", 40*time.Millisecond, "aggressive compaction driver interval")
	p99Limit := flag.Float64("p99-limit-ms", 150, "foreground write p99 gate in milliseconds")
	spaceLimit := flag.Float64("space-limit", 0.10, "extra backup space ratio gate")
	billionLimit := flag.Float64("billion-limit-seconds", 1800, "projected one-billion-key export gate")
	dir := flag.String("dir", "", "work root (default: temp dir, removed unless -keep)")
	keep := flag.Bool("keep", false, "keep the work directory and data files")
	jsonOut := flag.String("json", "artifacts/verification.json", "write JSON report here (empty disables)")
	flag.Parse()

	if *keyBytes < 10 {
		return errors.New("key-bytes must be at least 10 for the unique index tail")
	}
	if *writers <= 0 || *backups <= 0 || *writes <= 0 {
		return errors.New("writers, backups and writes must be positive")
	}

	root := *dir
	autoRoot := false
	if root == "" {
		temp, err := os.MkdirTemp("", "pitbackup-bench-")
		if err != nil {
			return err
		}
		root = temp
		autoRoot = true
	}
	if err := os.MkdirAll(root, 0o750); err != nil {
		return err
	}
	if !*keep && autoRoot {
		defer os.RemoveAll(root)
	} else {
		fmt.Printf("work root: %s\n", root)
	}

	cfg := workloadConfig{
		Root: root, Keys: *keys, KeyBytes: *keyBytes, ValueBytes: *valueBytes,
		Writers: *writers, Writes: *writes, DeleteFraction: *deleteFraction,
		Backups: *backups, CompactEvery: *compactEvery, Keep: *keep,
	}
	fmt.Printf("LSM consistent point-in-time backup acceptance\n")
	fmt.Printf("  workload : keys=%d key=%dB value=%dB writers=%d writes=%d del=%.0f%% backups=%d\n",
		cfg.Keys, cfg.KeyBytes, cfg.ValueBytes, cfg.Writers, cfg.Writes,
		cfg.DeleteFraction*100, cfg.Backups)

	result, err := runWorkload(cfg)
	if err != nil {
		return err
	}

	var totalDiff, totalResurrected int
	maxExtra := 0.0
	allRestoreOK := len(result.Backups) == cfg.Backups
	worstKPS := 0.0
	for _, b := range result.Backups {
		totalDiff += b.Diff.Missing + b.Diff.Extra + b.Diff.Mismatch
		totalResurrected += b.Diff.Resurrected
		if b.ExtraRatio > maxExtra {
			maxExtra = b.ExtraRatio
		}
		if !b.RestoreOK {
			allRestoreOK = false
		}
		if worstKPS == 0 || b.KeysPerSecond < worstKPS {
			worstKPS = b.KeysPerSecond
		}
	}
	projected := 0.0
	if worstKPS > 0 {
		projected = 1e9 / worstKPS
	}
	steadyKPS := 0.0
	steadyProjected := 0.0
	steadyDiffZero := true
	if result.Steady != nil {
		steadyKPS = result.Steady.KeysPerSecond
		steadyProjected = 1e9 / steadyKPS
		sd := result.Steady.Diff
		steadyDiffZero = sd.Missing+sd.Extra+sd.Mismatch == 0
	}
	gateProjected := steadyProjected
	if gateProjected == 0 {
		gateProjected = projected
	}
	overlapP99 := result.OverlapLatency.P99MS
	if result.OverlapLatency.Count == 0 {
		overlapP99 = result.WriteLatency.P99MS
	}

	gates := map[string]bool{
		"consistency_diff_zero":      totalDiff == 0,
		"deleted_resurrection_zero":  totalResurrected == 0,
		"backup_restore_roundtrip":   allRestoreOK,
		"write_p99_all_within_limit": result.WriteLatency.P99MS <= *p99Limit,
		"write_p99_overlap_limit":    overlapP99 <= *p99Limit,
		"extra_space_within_limit":   maxExtra <= *spaceLimit+1e-9,
		"steady_export_diff_zero":    steadyDiffZero,
		"billion_keys_30min":         gateProjected <= *billionLimit,
	}
	pass := true
	for _, ok := range gates {
		if !ok {
			pass = false
		}
	}

	host, _ := os.Hostname()
	report := gateReport{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339Nano),
		GoVersion:   runtime.Version(),
		NumCPU:      runtime.NumCPU(),
		Hostname:    host,
		Config: configReport{
			Keys: *keys, KeyBytes: *keyBytes, ValueBytes: *valueBytes,
			Writers: *writers, Writes: *writes, DeleteFraction: *deleteFraction,
			Backups: *backups, CompactEveryMS: int(cfg.CompactEvery / time.Millisecond),
			P99LimitMS: *p99Limit, SpaceLimit: *spaceLimit, BillionLimitS: *billionLimit,
		},
		Result: result,
		Projection: projection{
			SteadyKeysPerSecond:            steadyKPS,
			SteadyProjectedBillionSec:      steadyProjected,
			SteadyProjectedBillionMin:      steadyProjected / 60,
			InterleavedWorstKeysPerSecond:  worstKPS,
			InterleavedProjectedBillionSec: projected,
			ProjectedBillionSec:            gateProjected,
			ProjectedBillionMin:            gateProjected / 60,
			LimitSeconds:                   *billionLimit,
			ScaleNote:                      "The 1e9/30min gate projects from the converged steady-state export throughput; interleaved worst-case throughput is reported separately. Both are linear estimates, not a measured 1e9-key run.",
		},
		Gates: gates,
		Pass:  pass,
	}

	printReport(report, totalDiff, totalResurrected, maxExtra, overlapP99, gateProjected, steadyProjected, projected, *p99Limit, *spaceLimit, *billionLimit)

	if *jsonOut != "" {
		if err := os.MkdirAll(filepathDir(*jsonOut), 0o750); err != nil {
			return err
		}
		data, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(*jsonOut, append(data, '\n'), 0o640); err != nil {
			return err
		}
		fmt.Printf("report written: %s\n", *jsonOut)
	}
	if !pass {
		return errors.New("acceptance gates failed")
	}
	fmt.Println("RESULT: PASS")
	return nil
}

func filepathDir(path string) string {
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

func printReport(r gateReport, totalDiff, resurrected int, maxExtra, overlapP99, gateProjected, steadyProjected, interleavedProjected, p99Limit, spaceLimit, billionLimit float64) {
	fmt.Printf("  seed     : %.0f keys/s (%.2fs)\n", r.Result.SeedKeysPerSecond, r.Result.SeedSeconds)
	fmt.Printf("  scenario : %.2fs, compaction runs=%d, write samples=%d\n",
		r.Result.ScenarioSeconds, r.Result.CompactionReports, r.Result.WriteSamples)
	fmt.Printf("  writes   : p50=%.3f p95=%.3f p99=%.3f max=%.3f ms (all)\n",
		r.Result.WriteLatency.P50MS, r.Result.WriteLatency.P95MS, r.Result.WriteLatency.P99MS, r.Result.WriteLatency.MaxMS)
	fmt.Printf("  overlap  : p99=%.3f ms across %d samples (limit %.0f ms)\n",
		overlapP99, r.Result.OverlapLatency.Count, p99Limit)
	for _, b := range r.Result.Backups {
		fmt.Printf("  backup %d : seq=%d keys=%d export=%.2fs %.0f keys/s extra=%.3f%% diff=%d resurrect=%d restore=%v\n",
			b.Index, b.SnapshotSeq, b.KeyCount, b.ExportSeconds, b.KeysPerSecond,
			b.ExtraRatio*100, b.Diff.Missing+b.Diff.Extra+b.Diff.Mismatch, b.Diff.Resurrected, b.RestoreOK)
	}
	fmt.Printf("  space    : max extra=%.3f%% of active logical bytes (limit %.0f%%)\n", maxExtra*100, spaceLimit*100)
	if r.Result.Steady != nil {
		fmt.Printf("  scale    : steady export %.0f keys/s -> 1e9 projected %.0fs (%.1f min, gate basis, limit %.0fs)\n",
			r.Projection.SteadyKeysPerSecond, steadyProjected, steadyProjected/60, billionLimit)
	}
	fmt.Printf("  scale    : interleaved worst %.0f keys/s -> 1e9 projected %.0fs (%.1f min, diagnostic)\n",
		r.Projection.InterleavedWorstKeysPerSecond, interleavedProjected, interleavedProjected/60)
	for _, name := range []string{
		"consistency_diff_zero", "deleted_resurrection_zero", "backup_restore_roundtrip",
		"write_p99_all_within_limit", "write_p99_overlap_limit",
		"extra_space_within_limit", "steady_export_diff_zero", "billion_keys_30min",
	} {
		status := "PASS"
		if !r.Gates[name] {
			status = "FAIL"
		}
		fmt.Printf("  [%s] %s\n", status, name)
	}
}
