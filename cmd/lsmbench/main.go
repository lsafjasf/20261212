package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"time"

	"lsmreclaim/internal/lsm"
)

type report struct {
	GeneratedAt     string          `json:"generated_at"`
	GoVersion       string          `json:"go_version"`
	Keys            int             `json:"keys"`
	Rounds          int             `json:"rounds"`
	ValueBytes      int             `json:"value_bytes"`
	MaxFilesLimit   int             `json:"max_files_limit"`
	Prefix          scenarioResult  `json:"prefix_reclaim"`
	Normal          scenarioResult  `json:"normal"`
	CompactionRatio float64         `json:"compaction_ratio"`
	Gates           map[string]bool `json:"gates"`
	Pass            bool            `json:"pass"`
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	keys := flag.Int("keys", 24000, "number of live keys")
	rounds := flag.Int("rounds", 10, "compaction rounds")
	valueBytes := flag.Int("value-bytes", 256, "value payload size")
	memtable := flag.Int("memtable-bytes", 64<<10, "memtable flush threshold")
	targetFile := flag.Int64("target-file-bytes", 128<<10, "requested SST target size")
	maxFiles := flag.Int("max-files", 16, "prefix-reclaim file-count high water")
	dir := flag.String("dir", "", "optional parent directory for the run")
	jsonOut := flag.String("json-out", "", "write the complete report to this path")
	keep := flag.Bool("keep", false, "keep generated data files")
	probeWrites := flag.Int("probe-writes", 2000, "prefix-mode writes used for p99 under compaction")
	flag.Parse()

	cfg := config{
		Keys:        *keys,
		Rounds:      *rounds,
		ValueBytes:  *valueBytes,
		Memtable:    *memtable,
		TargetFile:  *targetFile,
		MaxFiles:    *maxFiles,
		ProbeWrites: *probeWrites,
	}
	root, auto, err := prepareRoot(*dir)
	if err != nil {
		return err
	}
	cfg.RootDir = root
	if !*keep {
		defer os.RemoveAll(root)
	} else if auto {
		fmt.Printf("kept benchmark data at %s\n", root)
	}

	normal, err := runScenario("normal", lsm.ModeNormal, cfg)
	if err != nil {
		return err
	}
	prefix, err := runScenario("prefix", lsm.ModePrefixReclaim, cfg)
	if err != nil {
		return err
	}
	ratio := 0.0
	if normal.CompactionMiBPerSec > 0 {
		ratio = prefix.CompactionMiBPerSec / normal.CompactionMiBPerSec
	}
	gates := map[string]bool{
		"query_diff_zero":         prefix.QueryDiff == 0,
		"space_amp_within_limit":  prefix.SpaceAmplification <= 1.4,
		"write_p99_within_limit":  prefix.WriteP99MS <= 135,
		"compaction_ratio_floor":  ratio >= 0.75,
		"temp_space_within_limit": prefix.TempPeakRatio <= 0.12+1e-9,
		"file_count_within_limit": prefix.MaxFilesObserved <= cfg.MaxFiles+1,
		"prefix_mode_was_enabled": prefix.PrefixReclaim,
	}
	pass := true
	for _, ok := range gates {
		if !ok {
			pass = false
		}
	}
	result := report{
		GeneratedAt:     time.Now().UTC().Format(time.RFC3339Nano),
		GoVersion:       runtime.Version(),
		Keys:            cfg.Keys,
		Rounds:          cfg.Rounds,
		ValueBytes:      cfg.ValueBytes,
		MaxFilesLimit:   cfg.MaxFiles + 1,
		Prefix:          prefix,
		Normal:          normal,
		CompactionRatio: ratio,
		Gates:           gates,
		Pass:            pass,
	}
	if *jsonOut != "" {
		data, err := json.MarshalIndent(result, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(*jsonOut, append(data, '\n'), 0o640); err != nil {
			return err
		}
	}
	printReport(result)
	if !pass {
		return errors.New("acceptance gates failed")
	}
	return nil
}

func prepareRoot(parent string) (string, bool, error) {
	if parent == "" {
		root, err := os.MkdirTemp("", "lsm-prefix-bench-")
		return root, true, err
	}
	if err := os.MkdirAll(parent, 0o750); err != nil {
		return "", false, err
	}
	root := filepath.Join(parent, fmt.Sprintf("run-%d", time.Now().UnixNano()))
	if err := os.MkdirAll(root, 0o750); err != nil {
		return "", false, err
	}
	return root, false, nil
}

func printReport(r report) {
	fmt.Printf("LSM high-cardinality prefix reclaim acceptance\n")
	fmt.Printf("  workload : %d keys x %d B, %d rounds\n", r.Keys, r.ValueBytes, r.Rounds)
	fmt.Printf("  queries  : diff=%d\n", r.Prefix.QueryDiff)
	fmt.Printf("  space    : amplification=%.3fx (limit 1.4x)\n", r.Prefix.SpaceAmplification)
	fmt.Printf("  writes   : p99=%.3f ms (limit 135 ms)\n", r.Prefix.WriteP99MS)
	fmt.Printf("  files    : observed=%d final=%d (limit %d)\n", r.Prefix.MaxFilesObserved, r.Prefix.FinalFiles, r.MaxFilesLimit)
	fmt.Printf("  compact  : %.1f MiB/s vs baseline %.1f MiB/s, ratio=%.3f (floor 0.75)\n",
		r.Prefix.CompactionMiBPerSec, r.Normal.CompactionMiBPerSec, r.CompactionRatio)
	fmt.Printf("  temp     : peak=%.2f%% of active (limit 12%%)\n", r.Prefix.TempPeakRatio*100)
	for _, name := range []string{
		"prefix_mode_was_enabled",
		"query_diff_zero",
		"space_amp_within_limit",
		"write_p99_within_limit",
		"compaction_ratio_floor",
		"temp_space_within_limit",
		"file_count_within_limit",
	} {
		status := "PASS"
		if !r.Gates[name] {
			status = "FAIL"
		}
		fmt.Printf("  [%s] %s\n", status, name)
	}
	if r.Pass {
		fmt.Printf("RESULT: PASS\n")
	} else {
		fmt.Printf("RESULT: FAIL\n")
	}
}
