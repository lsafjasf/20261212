package main

import (
	"context"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"lsmcommit/lsm"
)

type runConfig struct {
	Dir        string
	Writes     int
	Writers    int
	Confirmers int
	ValueBytes int
}

type sample struct {
	id    string
	key   []byte
	value []byte
	seen  bool
}

func runWorkload(rc runConfig) (report, error) {
	var out report
	cfg := lsm.DefaultConfig(rc.Dir)
	cfg.MemTableBytes = 4 << 20
	cfg.MaxMemoryBytes = 384 << 20
	db, err := lsm.Open(cfg)
	if err != nil {
		return out, err
	}
	ctx := context.Background()
	seeds := rc.Writers * 4
	for i := 0; i < seeds; i++ {
		id := fmt.Sprintf("seed-%04d", i)
		if _, err := db.PutWithID(ctx, id, []byte(id), []byte("seed")); err != nil {
			_ = db.Close()
			return out, err
		}
	}

	var peak atomic.Int64
	stopSampling := make(chan struct{})
	var sampleWG sync.WaitGroup
	sampleWG.Add(1)
	go func() {
		defer sampleWG.Done()
		for {
			updatePeak(&peak, db.MemoryUsage())
			select {
			case <-stopSampling:
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()

	items := make([]sample, rc.Writes)
	latencies := make(chan time.Duration, rc.Writes)
	confirmLatencies := make(chan time.Duration, rc.Confirmers*512+1)
	var writersWG sync.WaitGroup
	var failures atomic.Int32
	for w := 0; w < rc.Writers; w++ {
		writersWG.Add(1)
		go func(worker int) {
			defer writersWG.Done()
			for i := worker; i < rc.Writes; i += rc.Writers {
				id := fmt.Sprintf("demo-%06d", i)
				key := []byte(fmt.Sprintf("key-%06d", i))
				value := make([]byte, rc.ValueBytes)
				for j := range value {
					value[j] = byte((i + j) & 0xff)
				}
				items[i] = sample{id: id, key: key, value: value}
				start := time.Now()
				writeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
				res, err := db.PutWithID(writeCtx, id, key, value)
				cancel()
				latencies <- time.Since(start)
				if err != nil || res.State != lsm.StatePersisted {
					failures.Add(1)
					continue
				}
				items[i].seen = true
			}
		}(w)
	}
	var confirmWG sync.WaitGroup
	for c := 0; c < rc.Confirmers; c++ {
		confirmWG.Add(1)
		go func(worker int) {
			defer confirmWG.Done()
			for n := 0; n < 512; n++ {
				id := fmt.Sprintf("seed-%04d", (worker*7+n)%seeds)
				start := time.Now()
				conf, err := db.Confirm(ctx, id)
				confirmLatencies <- time.Since(start)
				if err != nil || conf.State != lsm.StatePersisted {
					failures.Add(1)
					return
				}
			}
		}(c)
	}
	writersWG.Wait()
	confirmWG.Wait()
	close(stopSampling)
	sampleWG.Wait()
	close(latencies)
	close(confirmLatencies)

	out.Writes = rc.Writes
	out.WriteP99Nanos = int64(percentileDurations(latencies, 0.99))
	out.ConfirmP99Nanos = int64(percentileDurations(confirmLatencies, 0.99))
	out.PeakMemoryBytes = peak.Load()
	metricsBefore := db.Metrics()
	out.Duplicates = metricsBefore.Duplicates
	out.DuplicateApplications = metricsBefore.DuplicateApplications
	if err := db.Close(); err != nil {
		return out, err
	}
	return verifyRecovered(rc, items, failures.Load(), out)
}

func verifyRecovered(rc runConfig, items []sample, failures int32, out report) (report, error) {
	ctx := context.Background()
	cfg := lsm.DefaultConfig(rc.Dir)
	start := time.Now()
	db, err := lsm.Open(cfg)
	if err != nil {
		return out, err
	}
	defer db.Close()
	out.RecoveryMS = float64(time.Since(start)) / float64(time.Millisecond)
	confirmStart := time.Now()
	for i := range items {
		if !items[i].seen {
			continue
		}
		conf, err := db.Confirm(ctx, items[i].id)
		if err != nil || conf.State != lsm.StatePersisted {
			failures++
			continue
		}
		value, ok, err := db.Get(ctx, items[i].key)
		if err != nil || !ok || string(value) != string(items[i].value) {
			out.FalseSuccess++
			failures++
			continue
		}
		retry, err := db.PutWithID(ctx, items[i].id, items[i].key, items[i].value)
		if err != nil || !retry.Duplicate || retry.State != lsm.StatePersisted {
			failures++
		}
		out.Persisted++
	}
	out.ConfirmationsOK = time.Since(confirmStart) <= 8*time.Second
	metrics := db.Metrics()
	out.NotCommitted = metrics.NotCommitted
	out.PendingRecovery = metrics.PendingRecovery
	out.TornWALRecords = metrics.TornWALRecords
	out.LogicalMemoryBytes = metrics.LogicalMemoryBytes
	var heap runtime.MemStats
	runtime.ReadMemStats(&heap)
	out.GoHeapAllocBytes = heap.Alloc
	out.FailedChecks = int(failures)
	out.StateConsistent = failures == 0 && out.Persisted == uint64(out.Writes)
	return out, nil
}

func updatePeak(peak *atomic.Int64, value int64) {
	for {
		old := peak.Load()
		if value <= old || peak.CompareAndSwap(old, value) {
			return
		}
	}
}

func percentileDurations(ch <-chan time.Duration, p float64) time.Duration {
	values := make([]time.Duration, 0, 1024)
	for d := range ch {
		values = append(values, d)
	}
	if len(values) == 0 {
		return 0
	}
	sort.Slice(values, func(i, j int) bool { return values[i] < values[j] })
	return values[int(float64(len(values)-1)*p)]
}
