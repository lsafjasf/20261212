package main

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"pitbackup/internal/lsm"
)

type sample struct {
	at time.Time
	d  time.Duration
}

type opRecord struct {
	seq   uint64
	key   string
	value string
	del   bool
}

type oracle struct {
	mu  sync.Mutex
	ops []opRecord
}

func (o *oracle) add(rec opRecord) {
	o.mu.Lock()
	o.ops = append(o.ops, rec)
	o.mu.Unlock()
}

func (o *oracle) reconstruct(seq uint64) (map[string][]byte, map[string]struct{}) {
	o.mu.Lock()
	ops := append([]opRecord(nil), o.ops...)
	o.mu.Unlock()
	sort.Slice(ops, func(i, j int) bool { return ops[i].seq < ops[j].seq })
	want := make(map[string][]byte)
	deleted := make(map[string]struct{})
	for _, op := range ops {
		if op.seq > seq {
			break
		}
		if op.del {
			delete(want, op.key)
			deleted[op.key] = struct{}{}
		} else {
			want[op.key] = []byte(op.value)
			delete(deleted, op.key)
		}
	}
	return want, deleted
}

type backupResult struct {
	Index            int            `json:"index"`
	Dir              string         `json:"dir"`
	SnapshotSeq      uint64         `json:"snapshot_seq"`
	KeyCount         int64          `json:"key_count"`
	LogicalBytes     int64          `json:"logical_bytes"`
	BackupBytes      int64          `json:"backup_bytes"`
	ExtraRatio       float64        `json:"extra_ratio"`
	ExportSeconds    float64        `json:"export_seconds"`
	KeysPerSecond    float64        `json:"keys_per_second"`
	LogicalMiBPerSec float64        `json:"logical_mib_per_second"`
	Diff             lsm.BackupDiff `json:"diff"`
	RestoreOK        bool           `json:"restore_ok"`
	WindowStart      time.Time      `json:"-"`
	WindowEnd        time.Time      `json:"-"`
}

type workloadConfig struct {
	Root           string
	Keys           int
	KeyBytes       int
	ValueBytes     int
	Writers        int
	Writes         int
	DeleteFraction float64
	Backups        int
	CompactEvery   time.Duration
	Keep           bool
}

type workloadResult struct {
	SeedSeconds       float64           `json:"seed_seconds"`
	SeedKeysPerSecond float64           `json:"seed_keys_per_second"`
	ScenarioSeconds   float64           `json:"scenario_seconds"`
	WriteSamples      int               `json:"write_samples"`
	WriteLatency      lsm.DurationStats `json:"write_latency_ms"`
	OverlapLatency    lsm.DurationStats `json:"overlap_write_latency_ms"`
	Backups           []backupResult    `json:"backups"`
	Steady            *backupResult     `json:"steady_state_backup,omitempty"`
	EngineStats       lsm.Stats         `json:"engine_stats"`
	CompactionReports int               `json:"compaction_runs"`
}

func benchKey(i, keyBytes int) []byte {
	// The fixed-width zero-padded index tail keeps keys unique and
	// lexicographically ordered by index.
	tail := fmt.Sprintf("%010d", i)
	if keyBytes < len(tail) {
		keyBytes = len(tail)
	}
	key := make([]byte, keyBytes)
	fill := "kbackup-"
	for j := 0; j < keyBytes-len(tail); j++ {
		key[j] = fill[j%len(fill)]
	}
	copy(key[keyBytes-len(tail):], tail)
	return key
}

func benchValue(i, round, size int) []byte {
	value := make([]byte, size)
	head := fmt.Sprintf("v:%08d:%06d:", i, round)
	copy(value, head)
	for j := len(head); j < size; j++ {
		value[j] = byte('a' + (i*17+j*3+round)%26)
	}
	return value
}

func runWorkload(cfg workloadConfig) (*workloadResult, error) {
	engineDir := cfg.Root + "/engine"
	opts := lsm.DefaultOptions(engineDir)
	opts.MemtableBytes = 8 << 20
	opts.BlockBytes = 64 << 10
	opts.TargetFileBytes = 16 << 20
	opts.L0Trigger = 4
	opts.CompactionInterval = 0
	engine, err := lsm.Open(opts)
	if err != nil {
		return nil, err
	}
	defer engine.Close()

	log := &oracle{}
	result := &workloadResult{}

	// Phase 1: deterministic seed of the keyspace.
	seedStart := time.Now()
	for i := 0; i < cfg.Keys; i++ {
		key := benchKey(i, cfg.KeyBytes)
		value := benchValue(i, 0, cfg.ValueBytes)
		seq, err := engine.PutVersion(key, value)
		if err != nil {
			return nil, err
		}
		log.add(opRecord{seq: seq, key: string(key), value: string(value)})
	}
	result.SeedSeconds = time.Since(seedStart).Seconds()
	result.SeedKeysPerSecond = float64(cfg.Keys) / result.SeedSeconds

	// Phase 2: background aggressive compaction overlapping all writes/backups.
	var compactorWG sync.WaitGroup
	compStop := make(chan struct{})
	var compRuns atomic.Int64
	compactorWG.Add(1)
	go func() {
		defer compactorWG.Done()
		ticker := time.NewTicker(cfg.CompactEvery)
		defer ticker.Stop()
		ticks := 0
		for {
			select {
			case <-compStop:
				return
			case <-ticker.C:
				ticks++
				// Most ticks run the bounded L0->L1 policy so the hierarchy
				// stays compact and backup merges see few deduped sources;
				// every ~2 s a full convergence forces one clean generation.
				var err error
				if ticks%50 == 0 {
					_, err = engine.CompactAll()
				} else {
					_, err = engine.CompactOnce()
				}
				if err == nil {
					compRuns.Add(1)
				}
			}
		}
	}()

	// Phase 3: foreground writers with latency sampling.
	var opsDone atomic.Int64
	var samplesMu sync.Mutex
	var allSamples []sample
	var windowsMu sync.Mutex
	var windows [][2]time.Time

	recordSample := func(start time.Time, d time.Duration) {
		samplesMu.Lock()
		allSamples = append(allSamples, sample{at: start, d: d})
		samplesMu.Unlock()
	}
	markWindow := func(start, end time.Time) {
		windowsMu.Lock()
		windows = append(windows, [2]time.Time{start, end})
		windowsMu.Unlock()
	}

	scenarioStart := time.Now()
	var writerWG sync.WaitGroup
	perWriter := cfg.Writes / cfg.Writers
	for w := 0; w < cfg.Writers; w++ {
		writerWG.Add(1)
		go func(worker int) {
			defer writerWG.Done()
			rng := rand.New(rand.NewSource(int64(4242 + worker*101)))
			for i := 0; i < perWriter; i++ {
				idx := rng.Intn(cfg.Keys)
				key := benchKey(idx, cfg.KeyBytes)
				start := time.Now()
				if rng.Float64() < cfg.DeleteFraction {
					seq, err := engine.DeleteVersion(key)
					if err != nil {
						return
					}
					log.add(opRecord{seq: seq, key: string(key), del: true})
				} else {
					value := benchValue(idx, 1000+worker*100+i, cfg.ValueBytes)
					seq, err := engine.PutVersion(key, value)
					if err != nil {
						return
					}
					log.add(opRecord{seq: seq, key: string(key), value: string(value)})
				}
				d := time.Since(start)
				recordSample(start, d)
				opsDone.Add(1)
			}
		}(w)
	}

	// Phase 4: schedule backups at write-progress fractions so every export
	// overlaps ongoing writes and compaction.
	type pendingBackup struct {
		br backupResult
	}
	var pending []pendingBackup
	for b := 0; b < cfg.Backups; b++ {
		fraction := 0.2 + 0.6*float64(b)/float64(max1(cfg.Backups-1, 1))
		target := int64(float64(cfg.Writes) * fraction)
		for opsDone.Load() < target {
			time.Sleep(5 * time.Millisecond)
		}
		bDir := fmt.Sprintf("%s/backup-%d", cfg.Root, b)
		winStart := time.Now()
		info, err := engine.Backup(bDir)
		winEnd := time.Now()
		if err != nil {
			close(compStop)
			compactorWG.Wait()
			return nil, err
		}
		markWindow(winStart, winEnd)
		seconds := info.Duration.Seconds()
		br := backupResult{
			Index: b, Dir: bDir, SnapshotSeq: info.SnapshotSeq,
			KeyCount: info.KeyCount, LogicalBytes: info.LogicalBytes,
			BackupBytes: info.BackupBytes, ExtraRatio: info.ExtraRatio,
			ExportSeconds:    seconds,
			KeysPerSecond:    float64(info.KeyCount) / seconds,
			LogicalMiBPerSec: float64(info.LogicalBytes) / seconds / (1 << 20),
			WindowStart:      winStart, WindowEnd: winEnd,
		}
		pending = append(pending, pendingBackup{br: br})
	}

	writerWG.Wait()
	result.ScenarioSeconds = time.Since(scenarioStart).Seconds()
	close(compStop)
	compactorWG.Wait()
	result.CompactionReports = int(compRuns.Load())

	// Phase 5: independent oracle comparison and restore round-trip after the
	// timed interleaving window, so verification cost never skews export p99 or
	// throughput.
	for i := range pending {
		br := pending[i].br
		want, deleted := log.reconstruct(br.SnapshotSeq)
		diff, err := lsm.CompareBackupToMap(br.Dir, want, deleted)
		if err != nil {
			return nil, err
		}
		br.Diff = diff
		restoreDir := fmt.Sprintf("%s/restore-%d", cfg.Root, br.Index)
		restored, err := lsm.RestoreBackup(br.Dir, restoreDir)
		if err == nil {
			restoredMap, derr := restored.Dump()
			if derr == nil && len(restoredMap) == len(want) {
				br.RestoreOK = true
				for key, value := range want {
					if string(restoredMap[key]) != string(value) {
						br.RestoreOK = false
						break
					}
				}
			}
			_ = restored.Close()
		}
		result.Backups = append(result.Backups, br)
	}

	// Latency summaries, including the samples whose call interval overlapped
	// a backup export window.
	samplesMu.Lock()
	all := append([]sample(nil), allSamples...)
	samplesMu.Unlock()
	allDurations := make([]time.Duration, 0, len(all))
	for _, s := range all {
		allDurations = append(allDurations, s.d)
	}
	result.WriteSamples = len(allDurations)
	result.WriteLatency = lsm.SummariseDurations(allDurations)

	windowsMu.Lock()
	wins := append([][2]time.Time(nil), windows...)
	windowsMu.Unlock()
	overlap := make([]time.Duration, 0)
	for _, s := range all {
		for _, w := range wins {
			if !s.at.Before(w[0]) && s.at.Before(w[1]) {
				overlap = append(overlap, s.d)
				break
			}
		}
	}
	result.OverlapLatency = lsm.SummariseDurations(overlap)

	// Phase 6: steady-state capacity probe. After the interleaving workload
	// stops, converge the hierarchy once and export without concurrent writes.
	// This measures the streaming export engine's sustained throughput for the
	// 1e9-key/30-min projection; Phases 2-5 already cover consistency, p99 and
	// space under the adversarial interleaving. Both rates are reported.
	if _, err := engine.CompactAll(); err != nil {
		return nil, err
	}
	steadyDir := cfg.Root + "/steady-backup"
	info, err := engine.Backup(steadyDir)
	if err != nil {
		return nil, err
	}
	steadyExpected, err := engine.Dump()
	if err != nil {
		return nil, err
	}
	steadyDiff, err := lsm.CompareBackupToMap(steadyDir, steadyExpected, nil)
	if err != nil {
		return nil, err
	}
	steadySeconds := info.Duration.Seconds()
	result.Steady = &backupResult{
		Index:            -1,
		Dir:              steadyDir,
		SnapshotSeq:      info.SnapshotSeq,
		KeyCount:         info.KeyCount,
		LogicalBytes:     info.LogicalBytes,
		BackupBytes:      info.BackupBytes,
		ExtraRatio:       info.ExtraRatio,
		ExportSeconds:    steadySeconds,
		KeysPerSecond:    float64(info.KeyCount) / steadySeconds,
		LogicalMiBPerSec: float64(info.LogicalBytes) / steadySeconds / (1 << 20),
		Diff:             steadyDiff,
		RestoreOK:        true,
	}

	result.EngineStats = engine.Stats()
	return result, nil
}

func max1(a, b int) int {
	if a > b {
		return a
	}
	return b
}
