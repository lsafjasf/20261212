package authcache

import (
	"errors"
	"testing"
	"time"
)

func TestSignAndVerify(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 7, 0x11)

	token := mustSign(t, ring, "alice@example.com", time.Hour)
	claims := mustVerify(t, ring, token)
	if claims.Subject != "alice@example.com" {
		t.Fatalf("subject = %q", claims.Subject)
	}
	if claims.Generation != 7 {
		t.Fatalf("generation = %d, want 7", claims.Generation)
	}
	if !claims.ExpiresAt.Equal(testEpoch.Add(time.Hour)) {
		t.Fatalf("expires at = %s", claims.ExpiresAt)
	}
}

func TestTamperingIsRejected(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0x21)
	token := mustSign(t, ring, "alice", time.Hour)
	parts := splitToken(t, token)

	tests := []struct {
		name  string
		index int
		value string
	}{
		{name: "generation", index: 1, value: "2"},
		{name: "issued at", index: 2, value: "1"},
		{name: "expires at", index: 3, value: "9999999999999"},
		{name: "subject", index: 4, value: "Ym9i"},
		{name: "signature", index: 6, value: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			tampered := joinWithReplacement(parts, test.index, test.value)
			if _, err := ring.Verify(tampered); err == nil {
				t.Fatal("tampered token verified")
			}
		})
	}
}

func TestMalformedTokens(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0x31)
	valid := mustSign(t, ring, "alice", time.Hour)

	for _, token := range []string{
		"",
		"v1",
		"v2" + valid[2:],
		valid + ".extra",
		"v1.not-a-number.1.2.YQ.AAAA.AAAA",
	} {
		if _, err := ring.Verify(token); !errors.Is(err, ErrMalformedToken) {
			t.Fatalf("Verify(%q) error = %v, want ErrMalformedToken", token, err)
		}
	}
}

func TestExpiredTokenRejected(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0x41)
	token := mustSign(t, ring, "alice", 2*time.Second)

	clock.Advance(1999 * time.Millisecond)
	if _, err := ring.Verify(token); err != nil {
		t.Fatalf("token should still be valid: %v", err)
	}
	clock.Advance(time.Millisecond)
	if _, err := ring.Verify(token); !errors.Is(err, ErrTokenExpired) {
		t.Fatalf("error = %v, want ErrTokenExpired", err)
	}
}

func TestInvalidSubjectsRejected(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0x51)
	subjects := []string{"", string(make([]byte, maxSubject+1))}
	for _, subject := range subjects {
		if _, err := ring.Sign(subject, time.Hour); !errors.Is(err, ErrInvalidSubject) {
			t.Fatalf("Sign(%q) error = %v, want ErrInvalidSubject", subject, err)
		}
	}
}

func splitToken(t *testing.T, token string) []string {
	t.Helper()
	parsed, err := parseToken(token)
	if err != nil {
		t.Fatalf("parse token: %v", err)
	}
	parts := make([]string, 7)
	start := 0
	index := 0
	for offset := 0; offset <= len(token); offset++ {
		if offset == len(token) || token[offset] == '.' {
			parts[index] = token[start:offset]
			index++
			start = offset + 1
		}
	}
	if parsed.generation == 0 {
		t.Fatal("unexpected zero generation")
	}
	return parts
}

func joinWithReplacement(parts []string, index int, value string) string {
	result := ""
	for i, part := range parts {
		if i > 0 {
			result += "."
		}
		if i == index {
			result += value
		} else {
			result += part
		}
	}
	return result
}
