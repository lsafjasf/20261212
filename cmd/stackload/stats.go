package main

import (
	"math"
	"sort"
	"strconv"
)

type LatencySummary struct {
	MinMS  float64 `json:"min_ms"`
	P50MS  float64 `json:"p50_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	P999MS float64 `json:"p999_ms"`
	MaxMS  float64 `json:"max_ms"`
}

type Outcome struct {
	LatencyNS       int64
	ServerLatencyNS int64
	Status          uint8
	Err             bool
}

type Aggregate struct {
	Attempted     int
	Succeeded     int
	Failed        int
	SuccessRate   float64
	Latency       LatencySummary
	ServerLatency LatencySummary
	Statuses      map[string]uint64
}

func aggregate(outcomes []Outcome) Aggregate {
	agg := Aggregate{
		Attempted: len(outcomes),
		Statuses:  make(map[string]uint64),
	}
	latencies := make([]int64, 0, len(outcomes))
	serverLatencies := make([]int64, 0, len(outcomes))
	for _, outcome := range outcomes {
		name := statusName(outcome.Status)
		if outcome.Err {
			name = "transport_error"
		}
		agg.Statuses[name]++
		if outcome.Err || outcome.Status != 0 {
			agg.Failed++
			continue
		}
		agg.Succeeded++
		latencies = append(latencies, outcome.LatencyNS)
		serverLatencies = append(serverLatencies, outcome.ServerLatencyNS)
	}
	if agg.Attempted > 0 {
		agg.SuccessRate = float64(agg.Succeeded) / float64(agg.Attempted)
	}
	if len(latencies) == 0 {
		return agg
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	agg.Latency = LatencySummary{
		MinMS:  nanosToMS(latencies[0]),
		P50MS:  nanosToMS(percentile(latencies, 0.50)),
		P95MS:  nanosToMS(percentile(latencies, 0.95)),
		P99MS:  nanosToMS(percentile(latencies, 0.99)),
		P999MS: nanosToMS(percentile(latencies, 0.999)),
		MaxMS:  nanosToMS(latencies[len(latencies)-1]),
	}
	sort.Slice(serverLatencies, func(i, j int) bool { return serverLatencies[i] < serverLatencies[j] })
	agg.ServerLatency = summarize(serverLatencies)
	return agg
}

func summarize(sorted []int64) LatencySummary {
	if len(sorted) == 0 {
		return LatencySummary{}
	}
	return LatencySummary{
		MinMS:  nanosToMS(sorted[0]),
		P50MS:  nanosToMS(percentile(sorted, 0.50)),
		P95MS:  nanosToMS(percentile(sorted, 0.95)),
		P99MS:  nanosToMS(percentile(sorted, 0.99)),
		P999MS: nanosToMS(percentile(sorted, 0.999)),
		MaxMS:  nanosToMS(sorted[len(sorted)-1]),
	}
}

func percentile(sorted []int64, p float64) int64 {
	index := int(math.Ceil(p*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func nanosToMS(ns int64) float64 {
	return float64(ns) / float64(1_000_000)
}

func statusName(status uint8) string {
	switch status {
	case 0:
		return "ok"
	case 1:
		return "timeout"
	case 2:
		return "bad_request"
	case 3:
		return "unavailable"
	default:
		return "status_" + strconv.Itoa(int(status))
	}
}
