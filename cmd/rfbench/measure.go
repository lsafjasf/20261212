package main

import (
	"math"
	"math/rand"
	"sort"
	"time"

	"lsm-range-filter/internal/rangefilter"
)

func percentileMS(durations []time.Duration, ratio float64) float64 {
	if len(durations) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	index := int(math.Round(ratio * float64(len(sorted)-1)))
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return float64(sorted[index].Nanoseconds()) / 1e6
}

func maxDurationMS(durations []time.Duration) float64 {
	if len(durations) == 0 {
		return 0
	}
	maximum := durations[0]
	for _, duration := range durations[1:] {
		if duration > maximum {
			maximum = duration
		}
	}
	return float64(maximum.Nanoseconds()) / 1e6
}

func measureLatency(engine *rangefilter.Engine, config options) LatencyReport {
	rng := rand.New(rand.NewSource(config.Seed ^ 0x517cc1b727220a95))
	durations := make([]time.Duration, config.LatencySamples)
	existingMisses := 0

	for sample := 0; sample < config.LatencySamples; sample++ {
		id := rng.Intn(config.Keys)
		key := benchmarkKey(id)
		started := time.Now()
		entry, found := engine.Get(key)
		durations[sample] = time.Since(started)
		if !found || len(entry.Value) != config.ValueBytes {
			existingMisses++
		}
	}

	p999 := percentileMS(durations, 0.999)
	maximum := maxDurationMS(durations)
	return LatencyReport{
		Samples:        config.LatencySamples,
		P50MS:          percentileMS(durations, 0.50),
		P99MS:          percentileMS(durations, 0.99),
		P999MS:         p999,
		MaxMS:          maximum,
		ExistingMisses: existingMisses,
		TailPass:       p999 <= tailLimitMS && maximum <= tailLimitMS,
	}
}

func scanFlat(records []rangefilter.Entry, visit func(rangefilter.Entry) bool) {
	for _, entry := range records {
		if !visit(entry) {
			return
		}
	}
}

func measureScan(records []rangefilter.Entry, engine *rangefilter.Engine, config options) ScanReport {
	checksum := uint64(1)
	visit := func(entry rangefilter.Entry) bool {
		checksum += uint64(len(entry.Key)) + uint64(len(entry.Value)) + uint64(entry.Key[0])
		return true
	}

	scanFlat(records, visit)
	engine.ScanAll(visit)

	var baselineTotal time.Duration
	var filteredTotal time.Duration
	for round := 0; round < config.ScanRounds; round++ {
		started := time.Now()
		scanFlat(records, visit)
		baselineTotal += time.Since(started)

		started = time.Now()
		engine.ScanAll(visit)
		filteredTotal += time.Since(started)
	}

	baselineMS := float64(baselineTotal.Nanoseconds()) / 1e6
	filteredMS := float64(filteredTotal.Nanoseconds()) / 1e6
	totalKeys := float64(config.Keys * config.ScanRounds)
	baselineKPS := totalKeys / (baselineMS / 1000)
	filteredKPS := totalKeys / (filteredMS / 1000)
	ratio := filteredKPS / baselineKPS

	return ScanReport{
		Keys:               config.Keys,
		Rounds:             config.ScanRounds,
		BaselineDurationMS: baselineMS,
		FilteredDurationMS: filteredMS,
		BaselineKeysPerSec: baselineKPS,
		FilteredKeysPerSec: filteredKPS,
		ThroughputRatio:    ratio,
		Pass:               ratio >= scanRatioFloor,
		Checksum:           checksum,
	}
}
