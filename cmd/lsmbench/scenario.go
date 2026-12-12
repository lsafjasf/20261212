package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"sort"
	"time"

	"lsmreclaim/internal/lsm"
)

type config struct {
	Keys        int
	Rounds      int
	ValueBytes  int
	Memtable    int
	TargetFile  int64
	MaxFiles    int
	RootDir     string
	ProbeWrites int
}

type scenarioResult struct {
	Mode                string  `json:"mode"`
	PrefixReclaim       bool    `json:"prefix_reclaim"`
	QueryDiff           int     `json:"query_diff"`
	SpaceAmplification  float64 `json:"space_amplification"`
	WriteP99MS          float64 `json:"write_p99_ms"`
	CompactionMiBPerSec float64 `json:"compaction_mib_per_sec"`
	TempPeakRatio       float64 `json:"temp_peak_ratio"`
	MaxFilesObserved    int     `json:"max_files_observed"`
	FinalFiles          int     `json:"final_files"`
	Compactions         uint64  `json:"compactions"`
	LogicalBytes        int64   `json:"logical_bytes"`
	PhysicalBytes       int64   `json:"physical_bytes"`
	ElapsedMS           float64 `json:"elapsed_ms"`
}

func makeKey(i int) []byte {
	key := make([]byte, 12)
	binary.BigEndian.PutUint16(key[:2], uint16(i*40503))
	copy(key[2:], fmt.Sprintf("%010d", i))
	return key
}

func makeValue(i, round, size int) []byte {
	out := make([]byte, size)
	copy(out, fmt.Sprintf("value:%08d:%03d:", i, round))
	for j := 19; j < len(out); j++ {
		out[j] = byte('a' + (i*31+j+round*7)%26)
	}
	return out
}

func runScenario(name string, mode lsm.Mode, cfg config) (scenarioResult, error) {
	opts := lsm.DefaultOptions(cfg.RootDir + "/" + name)
	opts.Mode = mode
	opts.MemtableBytes = cfg.Memtable
	opts.TargetFileBytes = cfg.TargetFile
	opts.MaxFiles = cfg.MaxFiles
	engine, err := lsm.Open(opts)
	if err != nil {
		return scenarioResult{}, err
	}
	defer engine.Close()

	reference := make(map[string][]byte, cfg.Keys)
	var probeLatencies []time.Duration
	queryDiff := 0
	start := time.Now()

	for i := 0; i < cfg.Keys; i++ {
		key := makeKey(i)
		value := makeValue(i, 0, cfg.ValueBytes)
		if err := engine.Put(key, value); err != nil {
			return scenarioResult{}, err
		}
		reference[string(key)] = value
	}

	for round := 1; round <= cfg.Rounds; round++ {
		for i := 0; i < cfg.Keys; i += 3 {
			key := makeKey(i)
			if (i+round)%211 == 0 {
				if err := engine.Delete(key); err != nil {
					return scenarioResult{}, err
				}
				delete(reference, string(key))
			} else {
				value := makeValue(i, round, cfg.ValueBytes)
				if err := engine.Put(key, value); err != nil {
					return scenarioResult{}, err
				}
				reference[string(key)] = value
			}
		}
		if _, err := engine.CompactOnce(); err != nil {
			return scenarioResult{}, fmt.Errorf("%s round %d: %w", name, round, err)
		}
		diff, err := compareDataset(engine, reference)
		if err != nil {
			return scenarioResult{}, err
		}
		queryDiff += diff
	}

	throughputStats := engine.Stats()
	if mode == lsm.ModePrefixReclaim {
		for n := 0; n < cfg.ProbeWrites; n++ {
			i := (n * 7919) % cfg.Keys
			key := makeKey(i)
			value := makeValue(i, 1000+n, cfg.ValueBytes)
			at := time.Now()
			if err := engine.Put(key, value); err != nil {
				return scenarioResult{}, err
			}
			if n%20 == 0 {
				if _, err := engine.CompactOnce(); err != nil {
					return scenarioResult{}, err
				}
			}
			probeLatencies = append(probeLatencies, time.Since(at))
			reference[string(key)] = value
		}
		if _, err := engine.CompactOnce(); err != nil {
			return scenarioResult{}, err
		}
		diff, err := compareDataset(engine, reference)
		if err != nil {
			return scenarioResult{}, err
		}
		queryDiff += diff
	}

	stats := engine.Stats()
	return scenarioResult{
		Mode:                string(mode),
		PrefixReclaim:       stats.PrefixReclaim,
		QueryDiff:           queryDiff,
		SpaceAmplification:  stats.SpaceAmplification,
		WriteP99MS:          percentileMS(probeLatencies, 0.99),
		CompactionMiBPerSec: throughputStats.CompactionThroughput() / (1 << 20),
		TempPeakRatio:       stats.TempPeakRatio,
		MaxFilesObserved:    stats.MaxFilesObserved,
		FinalFiles:          stats.Files,
		Compactions:         stats.Compactions,
		LogicalBytes:        stats.LogicalBytes,
		PhysicalBytes:       stats.PhysicalBytes,
		ElapsedMS:           float64(time.Since(start).Microseconds()) / 1000,
	}, nil
}

func compareDataset(engine *lsm.Engine, reference map[string][]byte) (int, error) {
	entries, err := engine.Scan(nil, nil)
	if err != nil {
		return 0, err
	}
	diff := 0
	seen := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		key := string(entry.Key)
		seen[key] = struct{}{}
		want, ok := reference[key]
		if !ok || !bytes.Equal(entry.Value, want) {
			diff++
		}
	}
	return diff + len(reference) - len(seen), nil
}

func percentileMS(values []time.Duration, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * p)
	return float64(sorted[idx].Microseconds()) / 1000
}
