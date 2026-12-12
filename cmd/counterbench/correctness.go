package main

import (
	"maps"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lsafjasf/20261212/countermerge/internal/counterstore"
)

func runCorrectness(cfg Config, dir string) (Correctness, *counterstore.Store, map[string]int64, error) {
	correctness := Correctness{SetupUpdates: cfg.SetupUpdates}
	options := counterstore.DefaultOptions(dir)
	options.SegmentMaxRecords = cfg.SegmentMaxRecords
	options.CompactThreshold = cfg.CompactThreshold
	options.MemoryLimitMB = cfg.MemoryLimitMB

	store, err := counterstore.Open(options)
	if err != nil {
		return correctness, nil, nil, err
	}
	store.EnableMergeRead()
	expected := make(map[string]int64)

	for i := 0; i < cfg.SetupUpdates; i++ {
		key := setupKey(i, cfg.Keys)
		delta := setupDelta(i, cfg.Keys)
		if err := store.Add(key, delta); err != nil {
			_ = store.Close()
			return correctness, nil, nil, err
		}
		expected[key] += delta
	}
	store.WaitForCompactions()
	if err := store.Close(); err != nil {
		return correctness, nil, nil, err
	}

	store, err = counterstore.Open(options)
	if err != nil {
		return correctness, nil, nil, err
	}
	store.EnableMergeRead()
	correctness.RestartMatchAfterSetup = maps.Equal(store.MergeAll(), expected)

	var phaseWG sync.WaitGroup
	var expectedMu sync.Mutex
	var phaseErr error
	var errorMu sync.Mutex
	reportError := func(err error) {
		if err == nil {
			return
		}
		errorMu.Lock()
		if phaseErr == nil {
			phaseErr = err
		}
		errorMu.Unlock()
	}

	hotStarted := make(chan struct{})
	phaseWG.Add(1)
	go func() {
		defer phaseWG.Done()
		if err := store.Add(hotKey, 1); err != nil {
			reportError(err)
			close(hotStarted)
			return
		}
		close(hotStarted)
		for i := 1; i < cfg.HotUpdates; i++ {
			if err := store.Add(hotKey, 1); err != nil {
				reportError(err)
				return
			}
		}
	}()

	for writerID := 0; writerID < cfg.Writers; writerID++ {
		phaseWG.Add(1)
		go func(id int) {
			defer phaseWG.Done()
			rng := rand.New(rand.NewSource(int64(4100 + id)))
			local := make(map[string]int64)
			updates := cfg.ConcurrentUpdates / cfg.Writers
			if id < cfg.ConcurrentUpdates%cfg.Writers {
				updates++
			}
			for i := 0; i < updates; i++ {
				key := concurrentKey(rng, cfg.Keys)
				if err := store.Add(key, 1); err != nil {
					reportError(err)
					return
				}
				local[key]++
			}
			expectedMu.Lock()
			for key, value := range local {
				expected[key] += value
			}
			expectedMu.Unlock()
		}(writerID)
	}

	var readWG sync.WaitGroup
	var sampleCount, zeroCount, regressionCount, outOfRangeCount int64
	quota := hotSampleTarget / cfg.Readers
	remainder := hotSampleTarget % cfg.Readers
	for readerID := 0; readerID < cfg.Readers; readerID++ {
		samples := quota
		if readerID < remainder {
			samples++
		}
		readWG.Add(1)
		go func(id, count int) {
			defer readWG.Done()
			<-hotStarted
			last := int64(0)
			for i := 0; i < count; i++ {
				value, ok := store.MergeGet(hotKey)
				atomic.AddInt64(&sampleCount, 1)
				if !ok || value <= 0 {
					atomic.AddInt64(&zeroCount, 1)
				}
				if value < last {
					atomic.AddInt64(&regressionCount, 1)
				}
				last = value
				if value < 1 || value > int64(cfg.HotUpdates) {
					atomic.AddInt64(&outOfRangeCount, 1)
				}
				time.Sleep(100 * time.Microsecond)
			}
		}(readerID, samples)
	}
	readWG.Wait()
	phaseWG.Wait()
	if phaseErr != nil {
		_ = store.Close()
		return correctness, nil, nil, phaseErr
	}

	correctness.ConcurrentHotSamples = int(sampleCount)
	correctness.ZeroHotReads = int(zeroCount)
	correctness.RegressionHotReads = int(regressionCount)
	correctness.OutOfRangeHotReads = int(outOfRangeCount)
	expected[hotKey] += int64(cfg.HotUpdates)

	store.WaitForCompactions()
	if err := store.Compact(); err != nil {
		_ = store.Close()
		return correctness, nil, nil, err
	}
	stats := store.Stats()
	correctness.CompactionCount = int(stats.Compactions)
	correctness.FragmentCount = stats.SealedFragments
	correctness.FinalMapMatch = maps.Equal(store.MergeAll(), expected)

	if err := store.Close(); err != nil {
		return correctness, nil, nil, err
	}
	finalStore, err := counterstore.Open(options)
	if err != nil {
		return correctness, nil, nil, err
	}
	finalStore.EnableMergeRead()
	correctness.FinalRestartMatch = maps.Equal(finalStore.MergeAll(), expected)
	return correctness, finalStore, expected, nil
}
