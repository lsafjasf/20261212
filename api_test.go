package authcache

import (
	"errors"
	"testing"
	"time"
)

func TestKeyRingValidation(t *testing.T) {
	if _, err := NewKeyRing(SigningKey{Generation: 1, Secret: []byte("short")}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("short secret error = %v, want ErrInvalidKey", err)
	}
	ring := newTestRing(t, newFakeClock(), 1, 0x12)
	if err := ring.Rotate(SigningKey{Generation: 2, Secret: testSecret(0x13)}, -time.Second); !errors.Is(err, ErrInvalidGrace) {
		t.Fatalf("negative grace error = %v, want ErrInvalidGrace", err)
	}
}

func TestSignRejectsInvalidTTL(t *testing.T) {
	ring := newTestRing(t, newFakeClock(), 1, 0x22)
	for _, ttl := range []time.Duration{0, -time.Second} {
		if _, err := ring.Sign("alice", ttl); !errors.Is(err, ErrInvalidTTL) {
			t.Fatalf("ttl %s error = %v, want ErrInvalidTTL", ttl, err)
		}
	}
}

func TestNewCacheValidation(t *testing.T) {
	tests := []CacheConfig{
		{Capacity: -1},
		{TTL: -time.Second},
		{Shards: 3},
	}
	for _, config := range tests {
		if _, err := NewCache(config); !errors.Is(err, ErrInvalidCacheConfig) {
			t.Fatalf("config %+v error = %v, want ErrInvalidCacheConfig", config, err)
		}
	}
}

func TestNewAuthenticatorValidation(t *testing.T) {
	cache, err := NewCache(CacheConfig{Capacity: 8})
	if err != nil {
		t.Fatal(err)
	}
	ring := newTestRing(t, newFakeClock(), 1, 0x32)
	if _, err := NewAuthenticator(nil, cache); err == nil {
		t.Fatal("nil key ring accepted")
	}
	if _, err := NewAuthenticator(ring, nil); err == nil {
		t.Fatal("nil cache accepted")
	}
}
