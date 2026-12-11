package main

import (
	"flag"
	"fmt"
	"os"
	"runtime"
	"time"
)

func main() {
	dir := flag.String("dir", "", "benchmark root directory (default: temporary directory)")
	jsonPath := flag.String("json", "artifacts/bench.json", "write machine-readable JSON report")
	keepDir := flag.Bool("keep-dir", false, "keep benchmark database directories")
	keys := flag.Int("keys", 200000, "number of keys in the online ingest")
	valueBytes := flag.Int("value-bytes", 64, "value size in bytes")
	pointWrites := flag.Int("point-writes", 200000, "number of concurrent point writes")
	writers := flag.Int("writers", 8, "number of point-writer goroutines")
	compactKeys := flag.Int("compact-keys", 200000, "keys in each compaction throughput measurement")
	compactChunks := flag.Int("compact-chunks", 8, "setup segments for compaction measurement")
	contentionKeys := flag.Int("contention-keys", 200000, "keys imported while measuring contended compaction")
	syncWAL := flag.Bool("sync-wal", true, "fsync each point-write WAL append")
	flag.Parse()

	if *keys <= 0 || *pointWrites <= 0 || *writers <= 0 || *compactKeys <= 0 || *valueBytes < 0 {
		fmt.Fprintln(os.Stderr, "invalid benchmark parameters")
		os.Exit(2)
	}

	root := *dir
	temporaryRoot := false
	if root == "" {
		temp, err := os.MkdirTemp("", "lsm-ingest-uid4-0074-*")
		if err != nil {
			panic(err)
		}
		root = temp
		temporaryRoot = true
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		panic(err)
	}
	if temporaryRoot && !*keepDir {
		defer os.RemoveAll(root)
	}

	p := params{
		Keys:           *keys,
		ValueBytes:     *valueBytes,
		PointWrites:    *pointWrites,
		Writers:        *writers,
		CompactKeys:    *compactKeys,
		CompactChunks:  *compactChunks,
		ContentionKeys: *contentionKeys,
		SyncWAL:        *syncWAL,
	}
	hostname, _ := os.Hostname()
	r := report{
		UID:         "4-0074",
		GeneratedAt: time.Now().UTC(),
		GoVersion:   runtime.Version(),
		OS:          runtime.GOOS,
		Arch:        runtime.GOARCH,
		Hostname:    hostname,
		Params: map[string]any{
			"keys":             p.Keys,
			"value_bytes":      p.ValueBytes,
			"point_writes":     p.PointWrites,
			"writers":          p.Writers,
			"compact_keys":     p.CompactKeys,
			"compact_chunks":   p.CompactChunks,
			"contention_keys":  p.ContentionKeys,
			"sync_wal":         p.SyncWAL,
			"target_billion":   billionKeys,
			"target_minutes":   targetImportMinutes,
			"write_p99_budget": writeP99Budget.String(),
			"compaction_drop":  0.25,
			"temp_extra_ratio": 0.12,
		},
		Notes: benchmarkNotes(*keys),
	}

	r.Ingest, r.WriteLatency, r.Space, r.Verification = runMainScenario(root, p)
	r.Compaction = measureCompaction(root, p)
	r.Pass = r.Ingest.Meets40Min &&
		r.WriteLatency.Pass &&
		r.Compaction.Pass &&
		r.Space.Pass &&
		r.Verification.Pass

	if err := writeJSON(*jsonPath, r); err != nil {
		fmt.Fprintf(os.Stderr, "write JSON report: %v\n", err)
		os.Exit(1)
	}
	printSummary(r)
	if !r.Pass {
		os.Exit(1)
	}
}

func benchmarkNotes(keys int) []string {
	notes := []string{
		"Correctness is checked by ScanLatest over every generated live key and by Go race/recovery tests.",
		"Space extra excludes the immutable segment being imported; that segment is the imported ordered dataset written once and atomically published.",
	}
	if keys >= billionKeys {
		notes = append(notes, "This report measures an actual one-billion-key ingest; projected one-billion time equals the measured ingest duration.")
	} else {
		notes = append(notes, "Small-scale throughput is extrapolated linearly to one billion keys; the one-billion artifact is produced separately with -keys=1000000000.")
	}
	return notes
}
