package authcache

import (
	"sync"
	"testing"
	"time"
)

var testEpoch = time.Unix(1_800_000_000, 0)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{now: testEpoch}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(duration time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(duration)
	c.mu.Unlock()
}

func testSecret(fill byte) []byte {
	secret := make([]byte, minimumSecretBytes)
	for index := range secret {
		secret[index] = fill
	}
	return secret
}

func newTestRing(t *testing.T, clock *fakeClock, generation Generation, fill byte) *KeyRing {
	t.Helper()
	ring, err := newKeyRing(SigningKey{
		Generation: generation,
		Secret:     testSecret(fill),
	}, clock.Now)
	if err != nil {
		t.Fatalf("new key ring: %v", err)
	}
	return ring
}

func mustSign(t *testing.T, ring *KeyRing, subject string, ttl time.Duration) string {
	t.Helper()
	token, err := ring.Sign(subject, ttl)
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return token
}

func mustVerify(t *testing.T, ring *KeyRing, token string) Claims {
	t.Helper()
	claims, err := ring.Verify(token)
	if err != nil {
		t.Fatalf("verify token: %v", err)
	}
	return claims
}
