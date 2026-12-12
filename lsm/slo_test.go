package lsm

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func percentile(durations []time.Duration, p float64) time.Duration {
	if len(durations) == 0 {
		return 0
	}
	vals := append([]time.Duration(nil), durations...)
	sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
	idx := int(float64(len(vals)-1) * p)
	return vals[idx]
}

func TestWriteP99DuringConcurrentConfirmation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.MemTableBytes = 256 << 10
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for i := 0; i < 100; i++ {
		id := fmt.Sprintf("seed-%03d", i)
		if _, err := db.PutWithID(ctx, id, []byte(id), []byte("seed")); err != nil {
			t.Fatal(err)
		}
	}

	const writers = 8
	const perWriter = 125
	latencies := make(chan time.Duration, writers*perWriter)
	var wg sync.WaitGroup
	var failures atomic.Int32
	confirmSamples := make([][]time.Duration, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for n := 0; n < 5000; n++ {
				id := fmt.Sprintf("seed-%03d", (worker*17)%100)
				start := time.Now()
				conf, err := db.Confirm(ctx, id)
				confirmSamples[worker] = append(confirmSamples[worker], time.Since(start))
				if err != nil || conf.State != StatePersisted {
					failures.Add(1)
					return
				}
			}
		}(i)
	}
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				id := fmt.Sprintf("w-%02d-%04d", worker, i)
				key := []byte(fmt.Sprintf("key-%02d-%04d", worker, i))
				start := time.Now()
				res, err := db.PutWithID(ctx, id, key, []byte("payload"))
				latencies <- time.Since(start)
				if err != nil || res.State != StatePersisted {
					failures.Add(1)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(latencies)

	if failures.Load() != 0 {
		t.Fatalf("failures=%d", failures.Load())
	}
	var writes, confirms []time.Duration
	for d := range latencies {
		writes = append(writes, d)
	}
	for _, sample := range confirmSamples {
		confirms = append(confirms, sample...)
	}
	p99 := percentile(writes, 0.99)
	if p99 > 140*time.Millisecond {
		t.Fatalf("write p99 = %s", p99)
	}
	if len(confirms) == 0 {
		t.Fatal("no confirmations sampled")
	}
	m := db.Metrics()
	if m.LogicalMemoryBytes > 384<<20 {
		t.Fatalf("logical memory = %d", m.LogicalMemoryBytes)
	}
	if m.FalseSuccess != 0 || m.DuplicateApplications != 0 {
		t.Fatalf("unsafe metrics = %+v", m)
	}
	t.Logf("write p99=%s confirm p99=%s memory=%d", p99, percentile(confirms, 0.99), m.LogicalMemoryBytes)
}

func TestConfirmationAndRecoveryWithinEightSeconds(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.MemTableBytes = 64 << 10
	cfg.FlushOnClose = false
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const count = 1200
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("recover-%04d", i)
		key := []byte(fmt.Sprintf("key-%04d", i))
		if _, err := db.PutWithID(ctx, id, key, []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	db, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	recovered := time.Since(start)
	defer db.Close()
	if recovered > 8*time.Second {
		t.Fatalf("recovery took %s", recovered)
	}
	confirmStart := time.Now()
	for i := 0; i < count; i++ {
		conf, err := db.Confirm(ctx, fmt.Sprintf("recover-%04d", i))
		if err != nil || conf.State != StatePersisted {
			t.Fatalf("confirm %d = %+v %v", i, conf, err)
		}
	}
	confirmElapsed := time.Since(confirmStart)
	for i := 0; i < count; i++ {
		value, ok, err := db.Get(ctx, []byte(fmt.Sprintf("key-%04d", i)))
		if err != nil || !ok || string(value) != "value" {
			t.Fatalf("key %d = %q %v %v", i, value, ok, err)
		}
	}
	if confirmElapsed > 8*time.Second {
		t.Fatalf("confirmation took %s", confirmElapsed)
	}
	t.Logf("recovery=%s confirmations=%s", recovered, confirmElapsed)
}

func TestMemoryBudget(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.MemTableBytes = 1 << 20
	cfg.MaxMemoryBytes = 12 << 20
	cfg.MaxRecordBytes = 2 << 20
	db, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const callers = 48
	value := make([]byte, 512<<10)
	var wg sync.WaitGroup
	var succeeded, rejected atomic.Int32
	successKeys := make(chan string, callers)
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			id := fmt.Sprintf("mem-%02d", i)
			key := fmt.Sprintf("mem-key-%02d", i)
			res, err := db.PutWithID(ctx, id, []byte(key), value)
			if err == nil {
				if res.State != StatePersisted {
					t.Errorf("success state = %s", res.State)
					return
				}
				succeeded.Add(1)
				successKeys <- key
				return
			}
			if !errors.Is(err, ErrMemoryLimit) || res.State == StatePersisted {
				t.Errorf("unexpected rejection: %+v %v", res, err)
				return
			}
			rejected.Add(1)
		}(i)
	}
	wg.Wait()
	close(successKeys)
	if succeeded.Load() == 0 || rejected.Load() == 0 {
		t.Fatalf("succeeded=%d rejected=%d", succeeded.Load(), rejected.Load())
	}
	if got := db.MemoryUsage(); got > cfg.MaxMemoryBytes {
		t.Fatalf("logical memory %d > budget %d", got, cfg.MaxMemoryBytes)
	}
	var heap runtime.MemStats
	runtime.ReadMemStats(&heap)
	if heap.Alloc > 384<<20 {
		t.Fatalf("go heap = %d", heap.Alloc)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for key := range successKeys {
		value, ok, err := db.Get(ctx, []byte(key))
		if err != nil || !ok || len(value) != 512<<10 {
			t.Fatalf("recovered %s: ok=%v err=%v len=%d", key, ok, err, len(value))
		}
	}
}
