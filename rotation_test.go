package authcache

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRotationGraceWindow(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0x61)
	oldToken := mustSign(t, ring, "alice", time.Hour)

	start := clock.Now()
	if err := ring.Rotate(SigningKey{
		Generation: 2,
		Secret:     testSecret(0x62),
	}, 10*time.Minute); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	if ring.Active() != 2 {
		t.Fatalf("active generation = %d, want 2", ring.Active())
	}

	newToken := mustSign(t, ring, "alice", time.Hour)
	if parsed, err := parseToken(newToken); err != nil || parsed.generation != 2 {
		t.Fatalf("new token generation = %d, error = %v", parsed.generation, err)
	}
	if claims := mustVerify(t, ring, oldToken); claims.Generation != 1 {
		t.Fatalf("old token generation = %d, want 1", claims.Generation)
	}

	deadline, ok := ring.GraceDeadline(1)
	if !ok || !deadline.Equal(start.Add(10*time.Minute)) {
		t.Fatalf("grace deadline = %s, %v", deadline, ok)
	}

	clock.Advance(10*time.Minute - time.Millisecond)
	if _, err := ring.Verify(oldToken); err != nil {
		t.Fatalf("old token rejected inside grace: %v", err)
	}
	clock.Advance(time.Millisecond)
	if _, err := ring.Verify(oldToken); !errors.Is(err, ErrGenerationExpired) {
		t.Fatalf("old token error = %v, want ErrGenerationExpired", err)
	}
	if _, err := ring.Verify(newToken); err != nil {
		t.Fatalf("new token rejected after old grace: %v", err)
	}
}

func TestLaterRotationDoesNotExtendGrace(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0x71)
	oldToken := mustSign(t, ring, "alice", 2*time.Hour)

	firstRotation := clock.Now()
	if err := ring.Rotate(SigningKey{Generation: 2, Secret: testSecret(0x72)}, 10*time.Minute); err != nil {
		t.Fatal(err)
	}
	clock.Advance(5 * time.Minute)
	if err := ring.Rotate(SigningKey{Generation: 3, Secret: testSecret(0x73)}, 10*time.Minute); err != nil {
		t.Fatal(err)
	}

	deadline, ok := ring.GraceDeadline(1)
	if !ok || !deadline.Equal(firstRotation.Add(10*time.Minute)) {
		t.Fatalf("generation 1 deadline = %s, %v; rotation must not extend it", deadline, ok)
	}
	clock.Advance(5*time.Minute + time.Millisecond)
	if _, err := ring.Verify(oldToken); !errors.Is(err, ErrGenerationExpired) {
		t.Fatalf("error = %v, want ErrGenerationExpired", err)
	}
}

func TestPruneExpiredGenerations(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0x74)
	oldToken := mustSign(t, ring, "alice", time.Hour)
	if err := ring.Rotate(SigningKey{Generation: 2, Secret: testSecret(0x75)}, time.Minute); err != nil {
		t.Fatal(err)
	}
	newToken := mustSign(t, ring, "alice", time.Hour)

	clock.Advance(time.Minute + time.Millisecond)
	if removed := ring.PruneExpired(); removed != 1 {
		t.Fatalf("pruned = %d, want 1", removed)
	}
	if removed := ring.PruneExpired(); removed != 0 {
		t.Fatalf("second prune = %d, want 0", removed)
	}
	if _, err := ring.Verify(oldToken); !errors.Is(err, ErrUnknownGeneration) {
		t.Fatalf("old token error = %v, want ErrUnknownGeneration", err)
	}
	if _, err := ring.Verify(newToken); err != nil {
		t.Fatalf("new token rejected after prune: %v", err)
	}
}

func TestCrossGenerationIsolation(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 10, 0x81)
	tokenGeneration10 := mustSign(t, ring, "shared-subject", time.Hour)

	if err := ring.Rotate(SigningKey{Generation: 11, Secret: testSecret(0x82)}, time.Hour); err != nil {
		t.Fatal(err)
	}
	tokenGeneration11 := mustSign(t, ring, "shared-subject", time.Hour)

	claims10 := mustVerify(t, ring, tokenGeneration10)
	claims11 := mustVerify(t, ring, tokenGeneration11)
	if claims10.Subject != claims11.Subject {
		t.Fatal("test subjects should match")
	}
	if claims10.Generation != 10 || claims11.Generation != 11 {
		t.Fatalf("generations = %d and %d", claims10.Generation, claims11.Generation)
	}

	parts := splitToken(t, tokenGeneration10)
	forged := joinWithReplacement(parts, 1, "11")
	if _, err := ring.Verify(forged); !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("generation-substitution error = %v, want ErrInvalidToken", err)
	}

	newRing := newTestRing(t, clock, 11, 0x82)
	if _, err := newRing.Verify(tokenGeneration10); !errors.Is(err, ErrUnknownGeneration) {
		t.Fatalf("isolated ring error = %v, want ErrUnknownGeneration", err)
	}
}

func TestRotationRejectsReusedOrOlderGenerations(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 5, 0x91)
	for _, generation := range []Generation{5, 4} {
		err := ring.Rotate(SigningKey{
			Generation: generation,
			Secret:     testSecret(0x92),
		}, time.Minute)
		if !errors.Is(err, ErrGenerationConflict) {
			t.Fatalf("generation %d error = %v, want ErrGenerationConflict", generation, err)
		}
	}
	err := ring.Rotate(SigningKey{Generation: 6, Secret: []byte("short")}, time.Minute)
	if !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("short key error = %v, want ErrInvalidKey", err)
	}
	if ring.Active() != 5 {
		t.Fatalf("active generation changed to %d", ring.Active())
	}
}

func TestConcurrentRotationHasNoFalseRejects(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0xa1)
	stableToken := mustSign(t, ring, "alice", time.Hour)

	const (
		readers   = 8
		rotations = 200
		grace     = 10 * time.Minute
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
				if _, err := ring.Verify(stableToken); err != nil {
					failures.Add(1)
				}
			}
		}()
	}

	for generation := Generation(2); generation <= rotations+1; generation++ {
		if err := ring.Rotate(SigningKey{
			Generation: generation,
			Secret:     testSecret(byte(generation)),
		}, grace); err != nil {
			close(stop)
			workers.Wait()
			t.Fatalf("rotation %d: %v", generation, err)
		}
	}
	close(stop)
	workers.Wait()
	if failures.Load() != 0 {
		t.Fatalf("false rejects during concurrent rotation = %d", failures.Load())
	}
	if ring.Active() != rotations+1 {
		t.Fatalf("active generation = %d", ring.Active())
	}
}

func TestTokensAlwaysUseActiveGeneration(t *testing.T) {
	clock := newFakeClock()
	ring := newTestRing(t, clock, 1, 0xb1)
	for generation := Generation(2); generation <= 50; generation++ {
		if err := ring.Rotate(SigningKey{
			Generation: generation,
			Secret:     testSecret(byte(generation + 20)),
		}, time.Hour); err != nil {
			t.Fatal(err)
		}
		token := mustSign(t, ring, "alice", time.Hour)
		parsed, err := parseToken(token)
		if err != nil {
			t.Fatal(err)
		}
		if parsed.generation != generation {
			t.Fatalf("issued generation = %d, active = %d", parsed.generation, generation)
		}
	}
}
