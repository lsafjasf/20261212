package main

import (
	"fmt"
	"math/rand"
	"time"

	"lsm-range-filter/internal/rangefilter"
)

func benchmarkKey(id int) string {
	return fmt.Sprintf("%016d", uint64(2*id))
}

func absentProbeKey(rng *rand.Rand, keyCount int) string {
	id := rng.Intn(keyCount)
	return fmt.Sprintf("%016d", uint64(2*id+1))
}

func deterministicValue(id, size int, seed int64) []byte {
	value := make([]byte, size)
	for index := range value {
		mixed := uint64(seed) ^ uint64(id)*0x9e3779b97f4a7c15 ^ uint64(index)*0xbf58476d1ce4e5b9
		value[index] = byte(mixed >> ((index % 8) * 8))
	}
	return value
}

func loadWorkload(config options) (*rangefilter.Engine, []rangefilter.Entry, time.Duration, error) {
	started := time.Now()
	engine, err := rangefilter.NewEngine(rangefilter.Config{
		TargetFPR:        config.TargetFPR,
		MemoryLimitBytes: config.MemoryLimitMB << 20,
	})
	if err != nil {
		return nil, nil, 0, err
	}

	segmentCount := config.Segments
	if segmentCount > config.Keys {
		segmentCount = config.Keys
	}
	keysPerSegment := (config.Keys + segmentCount - 1) / segmentCount

	for segmentIndex := 0; segmentIndex < segmentCount; segmentIndex++ {
		startID := segmentIndex * keysPerSegment
		endID := startID + keysPerSegment
		if endID > config.Keys {
			endID = config.Keys
		}
		entries := make([]rangefilter.Entry, 0, endID-startID)
		for id := startID; id < endID; id++ {
			entries = append(entries, rangefilter.Entry{
				Key:   benchmarkKey(id),
				Value: deterministicValue(id, config.ValueBytes, config.Seed),
			})
		}
		if _, err := engine.AddSegment(entries); err != nil {
			return nil, nil, 0, err
		}
	}

	var records []rangefilter.Entry
	for _, segment := range engine.Segments() {
		records = append(records, segment.Entries()...)
	}
	return engine, records, time.Since(started), nil
}
