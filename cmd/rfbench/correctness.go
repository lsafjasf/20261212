package main

import (
	"bytes"
	"math/rand"

	"lsm-range-filter/internal/rangefilter"
)

func measureCorrectness(engine *rangefilter.Engine, config options) CorrectnessReport {
	report := CorrectnessReport{}

	for _, segment := range engine.Segments() {
		for _, entry := range segment.Entries() {
			if entry.Deleted {
				continue
			}
			report.ExistingChecked++
			got, ok := engine.Get(entry.Key)
			if !ok || !bytes.Equal(got.Value, entry.Value) {
				report.ExistingMisses++
			}
		}
	}

	rng := rand.New(rand.NewSource(config.Seed))
	for probe := 0; probe < config.AbsentProbes; probe++ {
		key := absentProbeKey(rng, config.Keys)
		if _, found := engine.Get(key); found {
			report.AbsentUnexpected++
		}

		for _, segment := range engine.Segments() {
			result := segment.Lookup(key)
			switch {
			case result.RangeRejected:
				report.RangeRejected++
			case result.FilterNegative:
				report.FilterNegative++
			case result.FalsePositive:
				report.ExactMiss++
			case result.Found:
				report.AbsentUnexpected++
			}
		}
	}

	report.AbsentProbes = config.AbsentProbes
	if config.AbsentProbes > 0 {
		report.ObservedFPR = float64(report.ExactMiss) / float64(config.AbsentProbes)
	}
	report.ZeroMissPass = report.ExistingMisses == 0
	report.FPRPass = report.ObservedFPR < fprLimit
	return report
}
