package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"countermigration/counter"
)

type report struct {
	Updates             int     `json:"updates"`
	Counters            int     `json:"counters"`
	ConcurrentUpdates   int     `json:"concurrent_updates"`
	Reads               int     `json:"reads"`
	SnapshotDuration    string  `json:"snapshot_duration"`
	CatchUpDuration     string  `json:"catch_up_duration"`
	SwitchDuration      string  `json:"switch_duration"`
	TotalDuration       string  `json:"total_duration"`
	GenerationsCopied   int64   `json:"generations_copied"`
	DeltasCopied        int64   `json:"deltas_copied"`
	BaseBytes           int64   `json:"base_bytes"`
	PeakMigrationBytes  int64   `json:"peak_migration_bytes"`
	MigrationStoragePct float64 `json:"migration_storage_pct"`
	ReadP99             string  `json:"read_p99"`
	ValuesEqual         bool    `json:"values_equal"`
	WithinBudgets       bool    `json:"within_budgets"`
}

func key(i int) string {
	return fmt.Sprintf("counter:%09d", i)
}

func p99(samples []time.Duration) time.Duration {
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	return samples[int(float64(len(samples)-1)*0.99)]
}

func main() {
	updates := flag.Int("updates", 1_000_000, "updates loaded before migration")
	counters := flag.Int("counters", 200_000, "distinct counter keys")
	concurrent := flag.Int("concurrent", 10_000, "updates concurrent with migration")
	reads := flag.Int("reads", 100_000, "read samples for p99")
	flag.Parse()
	if *updates <= 0 || *counters <= 0 || *concurrent < 0 || *reads <= 0 {
		fmt.Fprintln(os.Stderr, "counts must be positive")
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	source := counter.NewStore()
	target := counter.NewStore()
	gateway := counter.NewGateway(source, target)
	for i := 0; i < *updates; i++ {
		if _, err := gateway.Update(counter.Update{Key: key(i % *counters), Delta: 1}); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}

	var completed atomic.Int64
	var writer sync.WaitGroup
	if *concurrent > 0 {
		writer.Add(1)
		go func() {
			defer writer.Done()
			for i := 0; i < *concurrent; i++ {
				if _, err := gateway.Update(counter.Update{Key: key(i % *counters), Delta: 1}); err == nil {
					completed.Add(1)
				}
			}
		}()
	}

	baseBytes := source.BaseBytes()
	stats, err := gateway.Migrate(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	writer.Wait()

	valuesEqual := target.Total() == int64(*updates)+completed.Load()
	storagePct := 0.0
	if baseBytes > 0 {
		storagePct = float64(stats.PeakMigrationBytes) / float64(baseBytes) * 100
	}

	rng := rand.New(rand.NewSource(29))
	latencies := make([]time.Duration, *reads)
	for i := range latencies {
		start := time.Now()
		if _, ok := gateway.Read(key(rng.Intn(*counters))); !ok {
			fmt.Fprintln(os.Stderr, "read missed during benchmark")
			os.Exit(1)
		}
		latencies[i] = time.Since(start)
	}
	readP99 := p99(latencies)
	within := valuesEqual &&
		stats.TotalDuration <= 10*time.Minute &&
		stats.SwitchDuration <= 5*time.Second &&
		storagePct <= 15 &&
		readP99 <= 100*time.Millisecond

	out := report{
		Updates:             *updates,
		Counters:            *counters,
		ConcurrentUpdates:   *concurrent,
		Reads:               *reads,
		SnapshotDuration:    stats.SnapshotDuration.String(),
		CatchUpDuration:     stats.CatchUpDuration.String(),
		SwitchDuration:      stats.SwitchDuration.String(),
		TotalDuration:       stats.TotalDuration.String(),
		GenerationsCopied:   stats.GenerationsCopied,
		DeltasCopied:        stats.DeltasCopied,
		BaseBytes:           baseBytes,
		PeakMigrationBytes:  stats.PeakMigrationBytes,
		MigrationStoragePct: storagePct,
		ReadP99:             readP99.String(),
		ValuesEqual:         valuesEqual,
		WithinBudgets:       within,
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if !within {
		os.Exit(1)
	}
}
