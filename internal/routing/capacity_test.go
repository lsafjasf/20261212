package routing

import (
	"bytes"
	"context"
	"runtime"
	"strconv"
	"testing"
	"time"
)

func TestMillionSessionMigrationBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("capacity test")
	}
	const sessions = 1_000_000
	const memoryBudget = 256 << 20

	router, err := NewRouter(RouterConfig{
		SigningKey:       bytes.Repeat([]byte{0x33}, 32),
		DefaultDomain:    "auth-old.example",
		SessionTTL:       time.Hour,
		ShardCount:       256,
		MigrationWorkers: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(router.Close)
	now := time.Now()
	claims := TokenClaims{
		TenantID:    "capacity-tenant",
		PrincipalID: "capacity-user",
		IssuedAt:    now.Unix(),
		ExpiresAt:   now.Add(2 * time.Hour).Unix(),
	}

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	populateStart := time.Now()
	for i := range sessions {
		claims.SessionID = SessionID("session-" + strconv.Itoa(i))
		token, err := router.tokens.Sign(claims)
		if err != nil {
			t.Fatalf("sign session %d: %v", i, err)
		}
		if _, err := router.Route(RouteInput{Token: token, TenantID: claims.TenantID}); err != nil {
			t.Fatalf("route session %d: %v", i, err)
		}
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	added := after.HeapAlloc - before.HeapAlloc
	if added > memoryBudget {
		t.Fatalf("routing state used %d MiB, budget is 256 MiB", added>>20)
	}
	if router.SessionCount() != sessions {
		t.Fatalf("session count = %d, want %d", router.SessionCount(), sessions)
	}
	t.Logf("populated %d sessions in %s; routing state %d MiB; p99 bound %s",
		sessions, time.Since(populateStart), added>>20, router.Metrics().RouteLatencyP99())

	if _, err := router.BeginMigration(
		claims.TenantID, "auth-old.example", "auth-new.example"); err != nil {
		t.Fatal(err)
	}
	commit, err := router.CommitMigration(claims.TenantID)
	if err != nil {
		t.Fatal(err)
	}
	if !commit.WithinSLA {
		t.Fatalf("commit took %s, SLA is %s", commit.Duration, SwitchSLABudget)
	}

	migrateStart := time.Now()
	result, err := router.MigrateTenant(context.Background(), claims.TenantID, 64)
	elapsed := time.Since(migrateStart)
	if err != nil {
		t.Fatal(err)
	}
	if result.Rehomed != sessions {
		t.Fatalf("rehomed = %d, want %d", result.Rehomed, sessions)
	}
	if elapsed > 10*time.Minute {
		t.Fatalf("migration took %s, budget is 10m", elapsed)
	}
	t.Logf("migrated %d sessions in %s (%0.f sessions/s)", result.Rehomed, elapsed,
		float64(result.Rehomed)/elapsed.Seconds())

	if _, err := router.CompleteMigration(claims.TenantID); err != nil {
		t.Fatal(err)
	}
	if got := router.Metrics().IdentityMismatchCount(); got != 0 {
		t.Fatalf("identity mismatches = %d, want 0", got)
	}
	if got := router.Metrics().DomainHopCount(); got != 0 {
		t.Fatalf("session domain hops = %d, want 0", got)
	}
}

func BenchmarkRouteExistingSession(b *testing.B) {
	router, err := NewRouter(RouterConfig{
		SigningKey:       bytes.Repeat([]byte{0x44}, 32),
		DefaultDomain:    "auth-old.example",
		SessionTTL:       time.Hour,
		ShardCount:       256,
		MigrationWorkers: 64,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(router.Close)
	now := time.Now()
	token, err := router.tokens.Sign(TokenClaims{
		TenantID:    "bench-tenant",
		PrincipalID: "bench-user",
		SessionID:   "bench-session",
		IssuedAt:    now.Unix(),
		ExpiresAt:   now.Add(time.Hour).Unix(),
	})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := router.Route(RouteInput{Token: token, TenantID: "bench-tenant"}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := router.Route(RouteInput{Token: token, TenantID: "bench-tenant"}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkTokenVerifyOnly(b *testing.B) {
	codec, err := NewTokenCodec(bytes.Repeat([]byte{0x45}, 32))
	if err != nil {
		b.Fatal(err)
	}
	now := time.Now()
	token, err := codec.Sign(TokenClaims{
		TenantID:    "bench-tenant",
		PrincipalID: "bench-user",
		SessionID:   "bench-session",
		IssuedAt:    now.Unix(),
		ExpiresAt:   now.Add(time.Hour).Unix(),
	})
	if err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := codec.Verify(token); err != nil {
			b.Fatal(err)
		}
	}
}
