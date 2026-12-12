package main

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"time"

	"tailreplica"
)

type followSummary struct {
	Path               string  `json:"path"`
	Transactions       int     `json:"transactions"`
	Frames             int     `json:"frames"`
	LastLSN            uint64  `json:"last_lsn"`
	LastTxnID          uint64  `json:"last_txn_id"`
	DuplicateLSN       int     `json:"duplicate_lsns"`
	LSNContinuityError int     `json:"lsn_continuity_errors"`
	LagP50MS           float64 `json:"lag_p50_ms"`
	LagP95MS           float64 `json:"lag_p95_ms"`
	LagP99MS           float64 `json:"lag_p99_ms"`
	LagMaxMS           float64 `json:"lag_max_ms"`
}

func runFollow(args []string) error {
	fs := newFlagSet("follow")
	path := fs.String("file", "wal.log", "WAL path")
	offset := fs.Int64("offset", 0, "committed byte offset to start from")
	interval := fs.Duration("interval", 5*time.Millisecond, "poll interval")
	idle := fs.Duration("idle-timeout", 2*time.Second, "stop after this long without a commit")
	stopAfter := fs.Int("stop-txns", 0, "stop after observing this many transactions")
	summaryPath := fs.String("summary", "", "write JSON summary to this path")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		*path = fs.Arg(0)
	}
	latencies := make([]time.Duration, 0, 1024)
	stats, err := tailreplica.Follow(*path, *offset, tailreplica.ScanExpectation{}, tailreplica.FollowOptions{
		Interval:    *interval,
		IdleTimeout: *idle,
		StopAfter:   *stopAfter,
	}, nil, func(txn tailreplica.Followed) error {
		latencies = append(latencies, txn.Latency)
		return nil
	})
	if err != nil {
		return err
	}
	result := followSummary{
		Path:               *path,
		Transactions:       stats.Transactions,
		Frames:             stats.Frames,
		LastLSN:            stats.LastLSN,
		LastTxnID:          stats.LastTxnID,
		DuplicateLSN:       stats.DuplicateLSN,
		LSNContinuityError: stats.LSNContinuityError,
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	result.LagP50MS = percentileMS(latencies, 0.50)
	result.LagP95MS = percentileMS(latencies, 0.95)
	result.LagP99MS = percentileMS(latencies, 0.99)
	if len(latencies) > 0 {
		result.LagMaxMS = durationMS(latencies[len(latencies)-1])
	}
	if *summaryPath != "" {
		if err := writeSummary(*summaryPath, result); err != nil {
			return err
		}
	}
	fmt.Printf("observed %d transactions, last_lsn=%d, p99=%.3fms, max=%.3fms\n",
		result.Transactions, result.LastLSN, result.LagP99MS, result.LagMaxMS)
	return nil
}

func percentileMS(values []time.Duration, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	index := int(float64(len(values))*p+0.999999) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(values) {
		index = len(values) - 1
	}
	return durationMS(values[index])
}

func durationMS(value time.Duration) float64 {
	return float64(value) / float64(time.Millisecond)
}

func writeSummary(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}
