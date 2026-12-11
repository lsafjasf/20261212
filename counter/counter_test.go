package counter

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testKey(i int) string {
	return fmt.Sprintf("counter:%08d", i)
}

func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	index := int(float64(len(samples)-1) * p)
	return samples[index]
}

func TestReplayIsIdempotent(t *testing.T) {
	source := NewStore()
	target := NewStore()
	if _, err := source.Apply(Update{Key: "orders", Delta: 10}); err != nil {
		t.Fatal(err)
	}
	snapshot := source.SnapshotShard(shardFor("orders"))
	if err := target.RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Apply(Update{Key: "orders", Delta: 5}); err != nil {
		t.Fatal(err)
	}
	generation, ok := source.SwapDirty(shardFor("orders"))
	if !ok {
		t.Fatal("expected a dirty generation")
	}
	if err := target.ApplyGeneration(generation); err != nil {
		t.Fatal(err)
	}
	if err := target.ApplyGeneration(generation); err != nil {
		t.Fatal(err)
	}
	got, _ := target.Read("orders")
	if got != 15 {
		t.Fatalf("replayed generation produced %d, want 15", got)
	}
}

func TestGenerationSupportsWideIntermediateDeltas(t *testing.T) {
	const maxInt64 = int64(^uint64(0) >> 1)
	source := NewStore()
	target := NewStore()
	if _, err := source.Apply(Update{Key: "wide", Delta: -maxInt64}); err != nil {
		t.Fatal(err)
	}
	snapshot := source.SnapshotShard(shardFor("wide"))
	if err := target.RestoreSnapshot(snapshot); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if _, err := source.Apply(Update{Key: "wide", Delta: maxInt64}); err != nil {
			t.Fatal(err)
		}
	}
	generation, ok := source.SwapDirty(shardFor("wide"))
	if !ok {
		t.Fatal("expected a dirty generation")
	}
	if err := target.ApplyGeneration(generation); err != nil {
		t.Fatal(err)
	}
	got, _ := target.Read("wide")
	if got != maxInt64 {
		t.Fatalf("target has %d, want %d", got, maxInt64)
	}
}

func TestConcurrentWritesAcrossCutover(t *testing.T) {
	const initialKeys = 20_000
	const writes = 300_000

	source := NewStore()
	target := NewStore()
	gateway := NewGateway(source, target)
	for i := 0; i < initialKeys; i++ {
		if _, err := gateway.Update(Update{Key: testKey(i), Delta: 1}); err != nil {
			t.Fatal(err)
		}
	}
	baseBytes := source.BaseBytes()

	var completed atomic.Int64
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		for i := 0; i < writes; i++ {
			key := testKey(i % initialKeys)
			if _, err := gateway.Update(Update{Key: key, Delta: 1}); err == nil {
				completed.Add(1)
			}
		}
	}()

	stats, err := gateway.Migrate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	writerWG.Wait()

	want := int64(initialKeys + completed.Load())
	if got := target.Total(); got != want {
		t.Fatalf("target total %d, want %d (lost or duplicated writes)", got, want)
	}
	if gateway.State() != ServingTarget {
		t.Fatalf("gateway state %s, want %s", gateway.State(), ServingTarget)
	}
	if stats.SwitchDuration > 5*time.Second {
		t.Fatalf("switch took %s, budget is 5s", stats.SwitchDuration)
	}
	if ratio := float64(stats.PeakMigrationBytes) / float64(baseBytes); ratio > 0.15 {
		t.Fatalf("peak migration storage %.2f%%, budget is 15%%", ratio*100)
	}
}

func TestStorageBoundWithManyWriters(t *testing.T) {
	const initialKeys = 50_000
	const writerCount = 32
	const writesPerWriter = 10_000

	source := NewStore()
	target := NewStore()
	gateway := NewGateway(source, target)
	for i := 0; i < initialKeys; i++ {
		if _, err := gateway.Update(Update{Key: testKey(i), Delta: 1}); err != nil {
			t.Fatal(err)
		}
	}
	baseBytes := source.BaseBytes()

	start := make(chan struct{})
	var completed atomic.Int64
	var writers sync.WaitGroup
	for worker := 0; worker < writerCount; worker++ {
		writers.Add(1)
		go func(worker int) {
			defer writers.Done()
			<-start
			for i := 0; i < writesPerWriter; i++ {
				key := testKey((worker*writesPerWriter + i) % initialKeys)
				if _, err := gateway.Update(Update{Key: key, Delta: 1}); err == nil {
					completed.Add(1)
				}
			}
		}(worker)
	}
	close(start)

	stats, err := gateway.Migrate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	writers.Wait()
	want := int64(initialKeys + completed.Load())
	if got := target.Total(); got != want {
		t.Fatalf("target total %d, want %d", got, want)
	}
	if ratio := float64(stats.PeakMigrationBytes) / float64(baseBytes); ratio > 0.15 {
		t.Fatalf("peak migration storage %.2f%%, budget is 15%%", ratio*100)
	}
}

func TestMillionUpdatesMeetMigrationBudgets(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping million-update budget test in short mode")
	}
	const keyCount = 200_000
	const updates = 1_000_000

	source := NewStore()
	target := NewStore()
	gateway := NewGateway(source, target)
	for i := 0; i < updates; i++ {
		key := testKey(i % keyCount)
		if _, err := gateway.Update(Update{Key: key, Delta: 1}); err != nil {
			t.Fatal(err)
		}
	}

	baseBytes := source.BaseBytes()
	stats, err := gateway.Migrate(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if stats.TotalDuration > 10*time.Minute {
		t.Fatalf("migration took %s, budget is 10m", stats.TotalDuration)
	}
	if stats.SwitchDuration > 5*time.Second {
		t.Fatalf("switch took %s, budget is 5s", stats.SwitchDuration)
	}
	if got := target.Total(); got != updates {
		t.Fatalf("target total %d, want %d", got, updates)
	}
	if err := VerifyEqual(source, target); err != nil {
		t.Fatal(err)
	}

	storageRatio := float64(stats.PeakMigrationBytes) / float64(baseBytes)
	if storageRatio > 0.15 {
		t.Fatalf("peak migration storage %.2f%%, budget is 15%%", storageRatio*100)
	}
	t.Logf("base=%d peak_migration=%d ratio=%.3f%% snapshot=%s switch=%s total=%s",
		baseBytes, stats.PeakMigrationBytes, storageRatio*100,
		stats.SnapshotDuration, stats.SwitchDuration, stats.TotalDuration)

	rng := rand.New(rand.NewSource(29))
	latencies := make([]time.Duration, 100_000)
	for i := range latencies {
		key := testKey(rng.Intn(keyCount))
		start := time.Now()
		value, ok := gateway.Read(key)
		latencies[i] = time.Since(start)
		if !ok || value <= 0 {
			t.Fatalf("unexpected read result for %s: value=%d ok=%t", key, value, ok)
		}
	}
	p99 := percentile(latencies, 0.99)
	if p99 > 100*time.Millisecond {
		t.Fatalf("read p99 %s, budget is 100ms", p99)
	}
	t.Logf("read p99=%s", p99)
}
