package authcache

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"
)

// TestMillionActiveTokensWithinFifteenMinutes is intentionally opt-in because
// a full run retains roughly one million token strings and cache entries.
//
//	AUTHCACHE_SCALE_TEST=1 go test -run TestMillionActiveTokensWithinFifteenMinutes -v
//
// AUTHCACHE_SCALE_TOKENS can lower the population for a quick smoke run.
func TestMillionActiveTokensWithinFifteenMinutes(t *testing.T) {
	if os.Getenv("AUTHCACHE_SCALE_TEST") != "1" {
		t.Skip("set AUTHCACHE_SCALE_TEST=1 to run the million-token acceptance test")
	}
	tokenCount := 1_000_000
	if value := os.Getenv("AUTHCACHE_SCALE_TOKENS"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil || parsed <= 0 {
			t.Fatalf("invalid AUTHCACHE_SCALE_TOKENS=%q", value)
		}
		tokenCount = parsed
	}

	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0x42)
	cache, err := NewCache(CacheConfig{
		Capacity: tokenCount + tokenCount/4,
		Shards:   256,
		TTL:      time.Hour,
		Clock:    clock.Now,
	})
	if err != nil {
		t.Fatal(err)
	}
	authenticator, err := NewAuthenticator(ring, cache)
	if err != nil {
		t.Fatal(err)
	}

	loadStart := time.Now()
	tokens := make([]string, tokenCount)
	for index := range tokens {
		tokens[index] = mustSign(t, ring, "user-"+strconv.Itoa(index), time.Hour)
		claims, err := authenticator.Authenticate(tokens[index])
		if err != nil {
			t.Fatalf("load token %d: %v", index, err)
		}
		if claims.Generation != 1 {
			t.Fatalf("load token %d generation = %d", index, claims.Generation)
		}
	}
	loadDuration := time.Since(loadStart)

	rotateStart := time.Now()
	if err := ring.Rotate(SigningKey{
		Generation: 2,
		Secret:     testSecret(0x43),
	}, 20*time.Minute); err != nil {
		t.Fatal(err)
	}
	rotateDuration := time.Since(rotateStart)

	sweepStart := time.Now()
	for index, token := range tokens {
		claims, err := authenticator.Authenticate(token)
		if err != nil {
			t.Fatalf("old token %d rejected during grace: %v", index, err)
		}
		if claims.Generation != 1 {
			t.Fatalf("old token %d mapped to generation %d", index, claims.Generation)
		}
	}
	sweepDuration := time.Since(sweepStart)

	newToken := mustSign(t, ring, "post-rotation-user", time.Hour)
	newClaims, err := authenticator.Authenticate(newToken)
	if err != nil {
		t.Fatal(err)
	}
	if newClaims.Generation != 2 {
		t.Fatalf("new token generation = %d", newClaims.Generation)
	}

	purgeStart := time.Now()
	removed, err := cache.PurgeGeneration(context.Background(), 1)
	if err != nil {
		t.Fatal(err)
	}
	purgeDuration := time.Since(purgeStart)

	t.Logf("tokens=%d load=%s rotate=%s old-token sweep=%s purge=%s removed=%d",
		tokenCount, loadDuration, rotateDuration, sweepDuration, purgeDuration, removed)
	if rotateDuration > 5*time.Second {
		t.Fatalf("rotation took %s, budget 5s", rotateDuration)
	}
	if sweepDuration+rotateDuration > 15*time.Minute {
		t.Fatalf("rotation plus old-token sweep took %s, budget 15m",
			sweepDuration+rotateDuration)
	}
	if purgeDuration > 15*time.Minute {
		t.Fatalf("purge took %s, budget 15m", purgeDuration)
	}
}
