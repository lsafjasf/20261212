package routing

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func newTestRouter(t *testing.T) *Router {
	t.Helper()
	router, err := NewRouter(RouterConfig{
		SigningKey:       bytes.Repeat([]byte{0x5a}, 32),
		DefaultDomain:    "auth-old.example",
		SessionTTL:       time.Hour,
		ShardCount:       64,
		MigrationWorkers: 16,
	})
	if err != nil {
		t.Fatalf("NewRouter: %v", err)
	}
	t.Cleanup(router.Close)
	return router
}

func signedToken(t *testing.T, router *Router, tenant TenantID, principal PrincipalID, session SessionID) string {
	t.Helper()
	now := time.Now()
	token, err := router.tokens.Sign(TokenClaims{
		TenantID:    tenant,
		PrincipalID: principal,
		SessionID:   session,
		IssuedAt:    now.Unix(),
		ExpiresAt:   now.Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	return token
}

func mustRoute(t *testing.T, router *Router, token string, tenant TenantID, presented DomainID) RouteResult {
	t.Helper()
	result, err := router.Route(RouteInput{
		Token:           token,
		TenantID:        tenant,
		PresentedDomain: presented,
	})
	if err != nil {
		t.Fatalf("Route: %v", err)
	}
	return result
}

func TestTenantIdentityIsolation(t *testing.T) {
	router := newTestRouter(t)
	tokenA := signedToken(t, router, "tenant-a", "alice", "shared-session-id")
	tokenB := signedToken(t, router, "tenant-b", "bob", "shared-session-id")

	first := mustRoute(t, router, tokenA, "tenant-a", "")
	second := mustRoute(t, router, tokenB, "tenant-b", "")
	if !first.SessionCreated || !second.SessionCreated {
		t.Fatalf("same raw session id must create independent tenant-scoped bindings: %#v %#v", first, second)
	}
	if first.AuthDomain != "auth-old.example" || second.AuthDomain != "auth-old.example" {
		t.Fatalf("unexpected domains: %s %s", first.AuthDomain, second.AuthDomain)
	}

	_, err := router.Route(RouteInput{Token: tokenA, TenantID: "tenant-b"})
	if !errors.Is(err, ErrTenantMismatch) {
		t.Fatalf("cross-tenant token error = %v, want ErrTenantMismatch", err)
	}
	if got := router.Metrics().IdentityMismatchCount(); got != 0 {
		t.Fatalf("identity mismatch count = %d, want 0", got)
	}
}

func TestPrincipalCannotChangeForSession(t *testing.T) {
	router := newTestRouter(t)
	first := signedToken(t, router, "tenant-a", "alice", "session-1")
	mustRoute(t, router, first, "tenant-a", "")

	second := signedToken(t, router, "tenant-a", "mallory", "session-1")
	_, err := router.Route(RouteInput{Token: second, TenantID: "tenant-a"})
	if !errors.Is(err, ErrIdentityMismatch) {
		t.Fatalf("principal swap error = %v, want ErrIdentityMismatch", err)
	}
	if got := router.Metrics().IdentityMismatchCount(); got != 1 {
		t.Fatalf("identity mismatch count = %d, want 1", got)
	}
}

func TestTamperedTokenIsRejected(t *testing.T) {
	router := newTestRouter(t)
	token := signedToken(t, router, "tenant-a", "alice", "session-1")
	index := strings.IndexByte(token, '.')
	tampered := token[:index+1] + "x" + token[index+2:]

	_, err := router.Route(RouteInput{Token: tampered, TenantID: "tenant-a"})
	if !errors.Is(err, ErrInvalidToken) {
		t.Fatalf("tampered token error = %v, want ErrInvalidToken", err)
	}
}

func TestExpiredSessionsAreSwept(t *testing.T) {
	registry := NewSessionRegistry(4, time.Minute)
	now := time.Unix(1_700_000_000, 0)
	registry.clock = func() time.Time { return now }
	key := makeSessionKey("tenant-a", "session-a")
	tenant := tenantIdentityTag("tenant-a")
	principal := principalIdentityTag("alice")
	if _, _, err := registry.BindIfAbsent(key, tenant, principal, 1, 0); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Minute)
	if removed := registry.SweepExpired(); removed != 1 {
		t.Fatalf("removed = %d, want 1", removed)
	}
	if count := registry.CountDomain(tenant, 1); count != 0 {
		t.Fatalf("remaining sessions = %d, want 0", count)
	}
}

func TestSessionDomainHopIsRejected(t *testing.T) {
	router := newTestRouter(t)
	token := signedToken(t, router, "tenant-a", "alice", "session-1")
	mustRoute(t, router, token, "tenant-a", "auth-old.example")

	if _, err := router.BeginMigration("tenant-a", "auth-old.example", "auth-new.example"); err != nil {
		t.Fatalf("BeginMigration: %v", err)
	}
	_, err := router.Route(RouteInput{
		Token:           token,
		TenantID:        "tenant-a",
		PresentedDomain: "auth-new.example",
	})
	if !errors.Is(err, ErrSessionDomainHop) {
		t.Fatalf("domain hop error = %v, want ErrSessionDomainHop", err)
	}
	if got := router.Metrics().DomainHopCount(); got != 1 {
		t.Fatalf("domain hop count = %d, want 1", got)
	}
}

func TestMigrationKeepsIdentityAndMovesDomainOnce(t *testing.T) {
	router := newTestRouter(t)
	oldSession := signedToken(t, router, "tenant-a", "alice", "old-session")
	mustRoute(t, router, oldSession, "tenant-a", "")

	plan, err := router.BeginMigration("tenant-a", "auth-old.example", "auth-new.example")
	if err != nil {
		t.Fatalf("BeginMigration: %v", err)
	}
	if plan.Phase != PhaseStaged {
		t.Fatalf("phase = %s, want staged", plan.Phase)
	}
	staged := mustRoute(t, router, oldSession, "tenant-a", "auth-old.example")
	if staged.AuthDomain != "auth-old.example" {
		t.Fatalf("staged domain = %s, want old", staged.AuthDomain)
	}

	commit, err := router.CommitMigration("tenant-a")
	if err != nil {
		t.Fatalf("CommitMigration: %v", err)
	}
	if !commit.WithinSLA || commit.Duration > SwitchSLABudget {
		t.Fatalf("commit duration %s exceeds SLA", commit.Duration)
	}

	freshToken := signedToken(t, router, "tenant-a", "carol", "new-session")
	fresh := mustRoute(t, router, freshToken, "tenant-a", "auth-new.example")
	if fresh.AuthDomain != "auth-new.example" {
		t.Fatalf("post-commit new session domain = %s, want new", fresh.AuthDomain)
	}
	stillPinned := mustRoute(t, router, oldSession, "tenant-a", "auth-old.example")
	if stillPinned.AuthDomain != "auth-old.example" {
		t.Fatalf("old session moved before rehome: %s", stillPinned.AuthDomain)
	}

	result, err := router.MigrateTenant(context.Background(), "tenant-a", 16)
	if err != nil {
		t.Fatalf("MigrateTenant: %v", err)
	}
	if result.Rehomed != 1 {
		t.Fatalf("rehomed = %d, want 1", result.Rehomed)
	}
	moved := mustRoute(t, router, oldSession, "tenant-a", "auth-new.example")
	if moved.AuthDomain != "auth-new.example" {
		t.Fatalf("old session domain after rehome = %s, want new", moved.AuthDomain)
	}
	if moved.PrincipalID != "alice" || moved.SessionID != "old-session" {
		t.Fatalf("identity changed during migration: %#v", moved)
	}
	if got := router.Metrics().DomainHopCount(); got != 0 {
		t.Fatalf("planned migration caused %d domain hops", got)
	}
	if got := router.Metrics().IdentityMismatchCount(); got != 0 {
		t.Fatalf("planned migration caused %d identity mismatches", got)
	}

	final, err := router.CompleteMigration("tenant-a")
	if err != nil {
		t.Fatalf("CompleteMigration: %v", err)
	}
	if final.Phase != PhaseDrained {
		t.Fatalf("final phase = %s, want drained", final.Phase)
	}
}

func TestCannotCompleteBeforeSourceIsDrained(t *testing.T) {
	router := newTestRouter(t)
	token := signedToken(t, router, "tenant-a", "alice", "session-1")
	mustRoute(t, router, token, "tenant-a", "")
	if _, err := router.BeginMigration("tenant-a", "auth-old.example", "auth-new.example"); err != nil {
		t.Fatal(err)
	}
	if _, err := router.CommitMigration("tenant-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := router.CompleteMigration("tenant-a"); !errors.Is(err, ErrSourceSessionsExist) {
		t.Fatalf("complete error = %v, want ErrSourceSessionsExist", err)
	}
}

func TestAbortStagedMigrationKeepsSourceDomain(t *testing.T) {
	router := newTestRouter(t)
	if _, err := router.BeginMigration("tenant-a", "auth-old.example", "auth-new.example"); err != nil {
		t.Fatal(err)
	}
	aborted, err := router.AbortMigration("tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if aborted.Phase != PhaseAborted {
		t.Fatalf("phase = %s, want aborted", aborted.Phase)
	}
	token := signedToken(t, router, "tenant-a", "alice", "after-abort")
	result := mustRoute(t, router, token, "tenant-a", "auth-old.example")
	if result.AuthDomain != "auth-old.example" {
		t.Fatalf("aborted migration admitted %s, want old domain", result.AuthDomain)
	}
	if _, err := router.CommitMigration("tenant-a"); !errors.Is(err, ErrPlanPhase) {
		t.Fatalf("commit after abort error = %v, want ErrPlanPhase", err)
	}
	if _, err := router.BeginMigration("tenant-a", "auth-old.example", "auth-new.example"); err != nil {
		t.Fatalf("begin after abort: %v", err)
	}
}

func TestAbortRejectedAfterCommit(t *testing.T) {
	router := newTestRouter(t)
	if _, err := router.BeginMigration("tenant-a", "auth-old.example", "auth-new.example"); err != nil {
		t.Fatal(err)
	}
	if _, err := router.CommitMigration("tenant-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := router.AbortMigration("tenant-a"); !errors.Is(err, ErrPlanPhase) {
		t.Fatalf("abort after commit error = %v, want ErrPlanPhase", err)
	}
}

func TestCommitIsAtomicWithSessionAdmission(t *testing.T) {
	router := newTestRouter(t)
	if _, err := router.BeginMigration("tenant-a", "auth-old.example", "auth-new.example"); err != nil {
		t.Fatal(err)
	}

	const requests = 500
	tokens := make([]string, requests)
	for i := range requests {
		tokens[i] = signedToken(t, router, "tenant-a", "alice",
			SessionID("concurrent-"+strconv.Itoa(i)))
	}
	results := make(chan RouteResult, requests)
	errors := make(chan error, requests)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range requests {
		wg.Add(1)
		go func(token string) {
			defer wg.Done()
			<-start
			result, err := router.Route(RouteInput{Token: token, TenantID: "tenant-a"})
			if err != nil {
				errors <- err
				return
			}
			results <- result
		}(tokens[i])
	}
	close(start)
	time.Sleep(time.Millisecond)
	if _, err := router.CommitMigration("tenant-a"); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	close(results)
	close(errors)

	for err := range errors {
		t.Fatalf("concurrent route: %v", err)
	}
	for result := range results {
		if result.AuthDomain == "auth-old.example" && result.Epoch != 1 {
			t.Fatalf("old domain has epoch %d, want 1", result.Epoch)
		}
		if result.AuthDomain == "auth-new.example" && result.Epoch != 2 {
			t.Fatalf("new domain has epoch %d, want 2", result.Epoch)
		}
	}
}
