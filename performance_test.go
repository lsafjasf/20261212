package authcache

import (
	"crypto/sha256"
	"fmt"
	"runtime"
	"sort"
	"testing"
	"time"
)

func TestAuthLatencyWithinBudget(t *testing.T) {
	ring, err := NewKeyRing(SigningKey{Generation: 1, Secret: testSecret(0xf1)})
	if err != nil {
		t.Fatal(err)
	}
	cache, err := NewCache(CacheConfig{Capacity: 8192, Shards: 64, TTL: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	authenticator, err := NewAuthenticator(ring, cache)
	if err != nil {
		t.Fatal(err)
	}

	const tokenCount = 2048
	tokens := make([]string, tokenCount)
	for index := range tokens {
		tokens[index] = mustSign(t, ring, fmt.Sprintf("user-%d", index), time.Hour)
		if _, err := authenticator.Authenticate(tokens[index]); err != nil {
			t.Fatal(err)
		}
	}

	const samples = 50_000
	baseline := make([]time.Duration, samples)
	for index := 0; index < samples; index++ {
		start := time.Now()
		if _, err := ring.Verify(tokens[index%tokenCount]); err != nil {
			t.Fatal(err)
		}
		baseline[index] = time.Since(start)
	}
	cached := make([]time.Duration, samples)
	for index := 0; index < samples; index++ {
		start := time.Now()
		if _, err := authenticator.Authenticate(tokens[index%tokenCount]); err != nil {
			t.Fatal(err)
		}
		cached[index] = time.Since(start)
	}

	baselineP99 := percentile(baseline, 0.99)
	cachedP99 := percentile(cached, 0.99)
	baselineMean := mean(baseline)
	cachedMean := mean(cached)
	t.Logf("direct verify mean/p99: %s / %s", baselineMean, baselineP99)
	t.Logf("cached auth  mean/p99: %s / %s", cachedMean, cachedP99)
	if cachedP99 > baselineP99+15*time.Millisecond {
		t.Fatalf("cached auth p99 overhead = %s, budget 15ms", cachedP99-baselineP99)
	}
	if cachedP99 > 15*time.Millisecond {
		t.Fatalf("cached auth p99 = %s, budget 15ms", cachedP99)
	}
}

func TestRotationLatencyWithinBudget(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0xf2)
	cache, err := NewCache(CacheConfig{
		Capacity: 100_000,
		Shards:   64,
		TTL:      time.Hour,
		Clock:    clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 100_000; index++ {
		cache.store(testDigest(index), testClaims(index, 1, clock.Now().Add(time.Hour)))
	}

	const rotations = 100
	var slowest time.Duration
	for generation := Generation(2); generation < 2+rotations; generation++ {
		start := time.Now()
		err := ring.Rotate(SigningKey{
			Generation: generation,
			Secret:     testSecret(byte(generation)),
		}, time.Hour)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		if elapsed > slowest {
			slowest = elapsed
		}
	}
	t.Logf("slowest rotation with 100k cached tokens: %s", slowest)
	if slowest > 5*time.Second {
		t.Fatalf("rotation latency = %s, budget 5s", slowest)
	}
}

type baselineEntry struct {
	claims    Claims
	expiresAt int64
}

func TestCacheMemoryWithinBaseline(t *testing.T) {
	if testing.Short() {
		t.Skip("memory measurement skipped in short mode")
	}
	const entries = 100_000
	subjects := make([]string, entries)
	nonce := "shared-nonce"
	expiresAt := testEpoch.Add(time.Hour)
	for index := range subjects {
		subjects[index] = fmt.Sprintf("user-%06d", index)
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	baseline := make(map[[sha256.Size]byte]baselineEntry, entries)
	for index := 0; index < entries; index++ {
		baseline[testDigest(index)] = baselineEntry{
			claims: Claims{
				Subject:    subjects[index],
				Generation: 1,
				IssuedAt:   testEpoch,
				ExpiresAt:  expiresAt,
				Nonce:      nonce,
			},
			expiresAt: expiresAt.UnixNano(),
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	baselineBytes := after.TotalAlloc - before.TotalAlloc
	runtime.KeepAlive(baseline)
	baseline = nil
	runtime.GC()

	runtime.GC()
	runtime.ReadMemStats(&before)
	cache, err := NewCache(CacheConfig{
		Capacity: entries,
		Shards:   64,
		TTL:      time.Hour,
		Clock:    func() time.Time { return testEpoch },
	})
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < entries; index++ {
		cache.store(testDigest(index), Claims{
			Subject:    subjects[index],
			Generation: 1,
			IssuedAt:   testEpoch,
			ExpiresAt:  expiresAt,
			Nonce:      nonce,
		})
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	cacheBytes := after.TotalAlloc - before.TotalAlloc
	ratio := float64(cacheBytes) / float64(baselineBytes)
	t.Logf("allocated baseline/cache: %d / %d bytes (%.1f%%)",
		baselineBytes, cacheBytes, ratio*100)
	if ratio > 1.30 {
		t.Fatalf("cache memory ratio = %.1f%%, budget 130%%", ratio*100)
	}
}

func percentile(samples []time.Duration, fraction float64) time.Duration {
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	index := int(float64(len(sorted)-1) * fraction)
	return sorted[index]
}

func mean(samples []time.Duration) time.Duration {
	var total time.Duration
	for _, sample := range samples {
		total += sample
	}
	return total / time.Duration(len(samples))
}
