package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

const hotKey = "bench-hot"
const hotSampleTarget = 5000
const latencyLimitMSValue = 45.0

func setupKey(index, keyCount int) string {
	return fmt.Sprintf("setup-%04d", index%keyCount)
}

func setupDelta(index, keyCount int) int64 {
	return int64((index%keyCount)%5 - 2)
}

func concurrentKey(rng *rand.Rand, keyCount int) string {
	return fmt.Sprintf("concurrent-%06d", rng.Intn(keyCount))
}

func writeKey(rng *rand.Rand, keyCount int) string {
	return fmt.Sprintf("write-key-%06d", rng.Intn(keyCount))
}

type adder func(key string, delta int64) error

func runWriteWorkers(writerCount, totalUpdates, keyCount int, add adder, seed int64) (float64, error) {
	if writerCount <= 0 {
		writerCount = 1
	}
	if totalUpdates <= 0 {
		return 0, nil
	}
	perWriter := totalUpdates / writerCount
	remainder := totalUpdates % writerCount

	start := time.Now()
	var waitGroup sync.WaitGroup
	var errorMu sync.Mutex
	var firstError error
	for writerID := 0; writerID < writerCount; writerID++ {
		count := perWriter
		if writerID < remainder {
			count++
		}
		waitGroup.Add(1)
		go func(id, count int) {
			defer waitGroup.Done()
			rng := rand.New(rand.NewSource(seed + int64(id)*1000003))
			for i := 0; i < count; i++ {
				key := writeKey(rng, keyCount)
				if err := add(key, 1); err != nil {
					errorMu.Lock()
					if firstError == nil {
						firstError = err
					}
					errorMu.Unlock()
					return
				}
			}
		}(writerID, count)
	}
	waitGroup.Wait()
	elapsed := time.Since(start)
	if firstError != nil {
		return 0, firstError
	}
	return float64(totalUpdates) / elapsed.Seconds(), nil
}

func buildReadKeys(keyCount int) []string {
	keys := make([]string, 0, keyCount*2+1)
	keys = append(keys, hotKey)
	for i := 0; i < keyCount; i++ {
		keys = append(keys, setupKey(i, keyCount))
	}
	for i := 0; i < keyCount; i++ {
		keys = append(keys, fmt.Sprintf("concurrent-%06d", i))
	}
	return keys
}

func runLatencySamples(readerCount, sampleCount int, keys []string, read func(string) (int64, bool)) []time.Duration {
	if readerCount <= 0 {
		readerCount = 1
	}
	if sampleCount <= 0 {
		return nil
	}
	perReader := sampleCount / readerCount
	remainder := sampleCount % readerCount
	results := make([][]time.Duration, readerCount)
	var waitGroup sync.WaitGroup
	for readerID := 0; readerID < readerCount; readerID++ {
		count := perReader
		if readerID < remainder {
			count++
		}
		waitGroup.Add(1)
		go func(id, count int) {
			defer waitGroup.Done()
			rng := rand.New(rand.NewSource(71000 + int64(id)*97))
			samples := make([]time.Duration, 0, count)
			for i := 0; i < count; i++ {
				key := keys[rng.Intn(len(keys))]
				start := time.Now()
				_, _ = read(key)
				samples = append(samples, time.Since(start))
			}
			results[id] = samples
		}(readerID, count)
	}
	waitGroup.Wait()
	all := make([]time.Duration, 0, sampleCount)
	for _, samples := range results {
		all = append(all, samples...)
	}
	return all
}
