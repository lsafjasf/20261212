package authcache

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCacheIsBounded(t *testing.T) {
	clock := newFakeClock()
	cache, err := NewCache(CacheConfig{
		Capacity: 100,
		TTL:      time.Minute,
		Shards:   8,
		Clock:    clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 1000; index++ {
		cache.store(testDigest(index), testClaims(index, 1, clock.Now().Add(time.Hour)))
	}
	stats := cache.Stats()
	if stats.Entries > 100 || stats.Capacity != 100 {
		t.Fatalf("entries/capacity = %d/%d", stats.Entries, stats.Capacity)
	}
	if stats.Evictions == 0 {
		t.Fatal("expected evictions at capacity")
	}
	if stats.Bytes <= 0 {
		t.Fatalf("estimated bytes = %d", stats.Bytes)
	}
}

func TestCacheExpiry(t *testing.T) {
	clock := newFakeClock()
	cache, err := NewCache(CacheConfig{
		Capacity: 16,
		TTL:      10 * time.Second,
		Shards:   2,
		Clock:    clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	digest := testDigest(1)
	cache.store(digest, testClaims(1, 1, clock.Now().Add(time.Hour)))
	if _, ok := cache.lookup(digest, 1); !ok {
		t.Fatal("cache miss before expiry")
	}

	clock.Advance(10 * time.Second)
	if _, ok := cache.lookup(digest, 1); ok {
		t.Fatal("cache hit at expiry")
	}
	stats := cache.Stats()
	if stats.Expired != 1 || stats.Entries != 0 {
		t.Fatalf("expired/entries = %d/%d", stats.Expired, stats.Entries)
	}
}

func TestCacheGenerationIsolation(t *testing.T) {
	clock := newFakeClock()
	cache, err := NewCache(CacheConfig{Capacity: 16, Shards: 2, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	digest := testDigest(2)
	claimsOne := testClaims(2, 1, clock.Now().Add(time.Hour))
	claimsOne.Subject = "generation-one"
	claimsTwo := testClaims(2, 2, clock.Now().Add(time.Hour))
	claimsTwo.Subject = "generation-two"

	cache.store(digest, claimsOne)
	if _, ok := cache.lookup(digest, 2); ok {
		t.Fatal("generation 2 hit generation 1 entry")
	}
	cache.store(digest, claimsTwo)
	if got, ok := cache.lookup(digest, 1); !ok || got.Subject != "generation-one" {
		t.Fatalf("generation 1 lookup = %q, %v", got.Subject, ok)
	}
	if got, ok := cache.lookup(digest, 2); !ok || got.Subject != "generation-two" {
		t.Fatalf("generation 2 lookup = %q, %v", got.Subject, ok)
	}
}

func TestPurgeGeneration(t *testing.T) {
	clock := newFakeClock()
	cache, err := NewCache(CacheConfig{Capacity: 1000, Shards: 8, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	index := 0
	for generation := Generation(1); generation <= 3; generation++ {
		for count := 0; count < 200; count++ {
			cache.store(testDigest(index), testClaims(index, generation, clock.Now().Add(time.Hour)))
			index++
		}
	}
	removed, err := cache.PurgeGeneration(context.Background(), 2)
	if err != nil {
		t.Fatal(err)
	}
	if removed != 200 {
		t.Fatalf("removed = %d, want 200", removed)
	}
	if entries := cache.Stats().Entries; entries != 400 {
		t.Fatalf("remaining entries = %d, want 400", entries)
	}
}

func TestPurgeGenerationHonorsCancellation(t *testing.T) {
	clock := newFakeClock()
	cache, err := NewCache(CacheConfig{Capacity: 1000, Shards: 32, Clock: clock.Now})
	if err != nil {
		t.Fatal(err)
	}
	for index := 0; index < 100; index++ {
		cache.store(testDigest(index), testClaims(index, 1, clock.Now().Add(time.Hour)))
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := cache.PurgeGeneration(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("purge error = %v, want context.Canceled", err)
	}
}

func TestAuthenticatorCachesAndHonorsGrace(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0xc1)
	cache, err := NewCache(CacheConfig{
		Capacity: 128,
		TTL:      time.Hour,
		Shards:   4,
		Clock:    clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	authenticator, err := NewAuthenticator(ring, cache)
	if err != nil {
		t.Fatal(err)
	}

	oldToken := mustSign(t, ring, "alice", time.Hour)
	first, err := authenticator.Authenticate(oldToken)
	if err != nil {
		t.Fatal(err)
	}
	second, err := authenticator.Authenticate(oldToken)
	if err != nil {
		t.Fatal(err)
	}
	if first.Generation != 1 || second.Generation != 1 {
		t.Fatalf("generations = %d, %d", first.Generation, second.Generation)
	}
	if stats := cache.Stats(); stats.Hits != 1 || stats.Misses != 1 {
		t.Fatalf("hits/misses = %d/%d", stats.Hits, stats.Misses)
	}

	if err := ring.Rotate(SigningKey{Generation: 2, Secret: testSecret(0xc2)}, 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	if claims, err := authenticator.Authenticate(oldToken); err != nil || claims.Generation != 1 {
		t.Fatalf("cached old token = %+v, %v", claims, err)
	}

	clock.Advance(10 * time.Minute)
	if _, err := authenticator.Authenticate(oldToken); !errors.Is(err, ErrGenerationExpired) {
		t.Fatalf("after grace error = %v, want ErrGenerationExpired", err)
	}

	newToken := mustSign(t, ring, "alice", time.Hour)
	newClaims, err := authenticator.Authenticate(newToken)
	if err != nil {
		t.Fatal(err)
	}
	if newClaims.Generation != 2 || newClaims.Subject != first.Subject {
		t.Fatalf("new claims = %+v", newClaims)
	}
}

func TestAuthenticatorRejectsTamperingBeforeCache(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0xd1)
	cache, _ := NewCache(CacheConfig{Capacity: 32, Shards: 2, Clock: clock.Now})
	authenticator, _ := NewAuthenticator(ring, cache)
	token := mustSign(t, ring, "alice", time.Hour)
	if _, err := authenticator.Authenticate(token); err != nil {
		t.Fatal(err)
	}

	parts := splitToken(t, token)
	parts[4] = "Ym9i"
	if _, err := authenticator.Authenticate(joinWithReplacement(parts, 4, "Ym9i")); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("tampered token error = %v", err)
	}
}

func TestConcurrentAuthenticatorRotationHasNoFalseRejects(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0xd2)
	cache, err := NewCache(CacheConfig{
		Capacity: 128,
		Shards:   4,
		Clock:    clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	authenticator, err := NewAuthenticator(ring, cache)
	if err != nil {
		t.Fatal(err)
	}
	stableToken := mustSign(t, ring, "alice", time.Hour)
	if _, err := authenticator.Authenticate(stableToken); err != nil {
		t.Fatal(err)
	}

	const (
		readers   = 8
		rotations = 200
	)
	stop := make(chan struct{})
	var failures atomic.Int64
	var workers sync.WaitGroup
	for worker := 0; worker < readers; worker++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				claims, err := authenticator.Authenticate(stableToken)
				if err != nil || claims.Generation != 1 {
					failures.Add(1)
				}
			}
		}()
	}

	for generation := Generation(2); generation <= rotations+1; generation++ {
		if err := ring.Rotate(SigningKey{
			Generation: generation,
			Secret:     testSecret(byte(generation)),
		}, time.Hour); err != nil {
			close(stop)
			workers.Wait()
			t.Fatalf("rotation %d: %v", generation, err)
		}
	}
	close(stop)
	workers.Wait()
	if failures.Load() != 0 {
		t.Fatalf("false rejects during cached concurrent rotation = %d", failures.Load())
	}
}

func TestCacheTTLCannotOutliveToken(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0xe1)
	cache, _ := NewCache(CacheConfig{
		Capacity: 32,
		TTL:      time.Hour,
		Shards:   2,
		Clock:    clock.Now,
	})
	authenticator, _ := NewAuthenticator(ring, cache)
	token := mustSign(t, ring, "alice", 5*time.Second)
	if _, err := authenticator.Authenticate(token); err != nil {
		t.Fatal(err)
	}
	clock.Advance(5 * time.Second)
	if _, err := authenticator.Authenticate(token); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("error = %v, want ErrTokenExpired", err)
	}
}

func testDigest(index int) [sha256.Size]byte {
	return sha256.Sum256([]byte(fmt.Sprintf("token-%d", index)))
}

func testClaims(index int, generation Generation, expiresAt time.Time) Claims {
	return Claims{
		Subject:    fmt.Sprintf("user-%d", index),
		Generation: generation,
		IssuedAt:   expiresAt.Add(-time.Hour),
		ExpiresAt:  expiresAt,
		Nonce:      fmt.Sprintf("nonce-%d", index),
	}
}
