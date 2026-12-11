package quota

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func assertManagerInvariants(t *testing.T, m *Manager) {
	t.Helper()
	for _, regionID := range m.regions() {
		ledger, ok := m.Ledger(regionID)
		if !ok {
			t.Fatalf("missing ledger for %s", regionID)
		}
		snap := ledger.Snapshot()
		if !snap.NonNegative() {
			t.Errorf("region %s has negative accounting: %+v", regionID, snap)
		}
		if snap.OwnUsed+snap.ExternalUsed+snap.LentReserved > snap.Base {
			t.Errorf("region %s exceeds base quota: %+v", regionID, snap)
		}
		pool, _ := m.Pool(regionID)
		for _, lease := range pool.ActiveLeases() {
			consumed, unused := lease.Settlement()
			if consumed+unused != lease.Amount {
				t.Errorf("lease %s unbalanced: consumed=%d unused=%d amount=%d", lease.ID, consumed, unused, lease.Amount)
			}
		}
	}
	snapshot := m.Broker().Snapshot()
	for regionID, account := range snapshot.Accounts {
		if account.Quota < 0 || account.LentPrincipal < 0 || account.BorrowConsumed < 0 ||
			account.ReturnedUnused < 0 || account.Free() < 0 {
			t.Errorf("broker account %s negative: %+v", regionID, account)
		}
		if account.LentPrincipal+account.BorrowConsumed > account.Quota {
			t.Errorf("broker account %s oversold: %+v", regionID, account)
		}
	}
	for _, grant := range snapshot.Grants {
		if !grant.Balanced() {
			t.Errorf("grant %s unbalanced: %+v", grant.ID, grant)
		}
	}
}

func TestBorrowPartialConsumptionReturnSettlesExactly(t *testing.T) {
	m := NewManager(DefaultConfig())
	m.RegisterRegion("east-lender", 1000)
	m.RegisterRegion("west-borrower", 10)

	grant, err := m.Borrow(LoanRequest{
		Lender: "east-lender", Borrower: "west-borrower", Window: 0, Amount: 300,
	})
	if err != nil {
		t.Fatal(err)
	}

	var ownOK, borrowOK int
	for i := 0; i < 10; i++ {
		decision := m.Allow("west-borrower")
		if !decision.OK || decision.Source != SourceOwn {
			t.Fatalf("own request %d: %+v", i, decision)
		}
		ownOK++
	}
	for i := 0; i < 120; i++ {
		decision := m.Allow("west-borrower")
		if !decision.OK || decision.Source != SourceBorrow {
			t.Fatalf("borrow request %d: %+v", i, decision)
		}
		borrowOK++
	}
	if ownOK != 10 || borrowOK != 120 {
		t.Fatalf("sources own=%d borrow=%d", ownOK, borrowOK)
	}

	settled, err := m.Return(grant.ID)
	if err != nil {
		t.Fatal(err)
	}
	if settled.Consumed != 120 || settled.Unused != 180 || settled.Status != GrantReturned {
		t.Fatalf("unexpected settlement: %+v", settled)
	}
	if !settled.Balanced() {
		t.Fatalf("settled grant not balanced: %+v", settled)
	}

	lender := m.RegisterRegion("east-lender", 1000)
	lenderSnap := lender.Snapshot()
	if lenderSnap.OwnUsed != 0 || lenderSnap.ExternalUsed != 120 ||
		lenderSnap.LentReserved != 0 || lenderSnap.Free != 880 {
		t.Fatalf("lender after return mismatch: %+v", lenderSnap)
	}
	borrower, _ := m.Ledger("west-borrower")
	borrowerSnap := borrower.Snapshot()
	if borrowerSnap.OwnUsed != 10 || borrowerSnap.BorrowConsumed != 120 ||
		borrowerSnap.Base-borrowerSnap.OwnUsed < 0 {
		t.Fatalf("borrower after return has negative or wrong balance: %+v", borrowerSnap)
	}
	if pool, _ := m.Pool("west-borrower"); pool.Len() != 0 {
		t.Fatalf("borrow lease still active: %d", pool.Len())
	}
	account, _ := m.Broker().Account("east-lender")
	if account.BorrowConsumed != 120 || account.ReturnedUnused != 180 || account.Free() != 880 {
		t.Fatalf("broker account mismatch: %+v", account)
	}

	again, err := m.Return(grant.ID)
	if err != nil || again.Consumed != 120 || again.Unused != 180 {
		t.Fatalf("idempotent return failed: %+v %v", again, err)
	}
	if decision := m.Allow("west-borrower"); decision.OK {
		t.Fatal("borrower must not admit after grant returned and own quota exhausted")
	}

	for i := 0; i < 880; i++ {
		if !lender.TryAdmitOwn() {
			t.Fatalf("lender free token %d should be available", i)
		}
	}
	if lender.TryAdmitOwn() {
		t.Fatal("lender quota must be exactly exhausted after settled borrow")
	}
	assertManagerInvariants(t, m)
}

func TestBorrowHardCapAndLenderExhaustion(t *testing.T) {
	m := NewManager(DefaultConfig())
	m.RegisterRegion("lender", 100)
	m.RegisterRegion("borrower", 0)

	grant, err := m.Borrow(LoanRequest{
		Lender: "lender", Borrower: "borrower", Window: 0, Amount: 40,
	})
	if err != nil {
		t.Fatal(err)
	}

	var accepted int64
	for i := 0; i < 1000; i++ {
		if m.Allow("borrower").OK {
			accepted++
		}
	}
	if accepted != 40 {
		t.Fatalf("borrower excess admissions = %d, want exactly 40", accepted)
	}
	settled, err := m.Return(grant.ID)
	if err != nil {
		t.Fatal(err)
	}
	if settled.Consumed != 40 || settled.Unused != 0 {
		t.Fatalf("full-consumption return mismatch: %+v", settled)
	}

	if _, err := m.Borrow(LoanRequest{
		Lender: "lender", Borrower: "second", Window: 0, Amount: 61,
	}); err == nil {
		t.Fatal("loan above remaining lender quota must fail")
	}
	m.RegisterRegion("second", 0)
	second, err := m.Borrow(LoanRequest{
		Lender: "lender", Borrower: "second", Window: 0, Amount: 60,
	})
	if err != nil {
		t.Fatalf("loan for remaining 60 should succeed: %v", err)
	}
	if _, err := m.Return(second.ID); err != nil {
		t.Fatal(err)
	}
	assertManagerInvariants(t, m)
}

func TestConcurrentBorrowTrafficPreservesExactCaps(t *testing.T) {
	m := NewManager(Config{ReconcileInterval: time.Millisecond, ConvergenceDeadline: time.Second})
	m.RegisterRegion("lender", 100_000)
	m.RegisterRegion("borrower", 1_000)
	grant, err := m.Borrow(LoanRequest{
		Lender: "lender", Borrower: "borrower", Window: 0, Amount: 40_000,
	})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	var borrowerAccepted, lenderAccepted atomic.Int64
	for worker := 0; worker < 16; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5_000; i++ {
				if m.Allow("borrower").OK {
					borrowerAccepted.Add(1)
				}
			}
		}()
	}
	for worker := 0; worker < 16; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 4_000; i++ {
				if m.Allow("lender").OK {
					lenderAccepted.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	if borrowerAccepted.Load() != 41_000 {
		t.Fatalf("borrower accepted %d, want hard cap 41000", borrowerAccepted.Load())
	}
	if lenderAccepted.Load() != 60_000 {
		t.Fatalf("lender accepted %d, want own cap 60000 while 40000 reserved", lenderAccepted.Load())
	}

	settled, err := m.Return(grant.ID)
	if err != nil {
		t.Fatal(err)
	}
	if settled.Consumed != 40_000 || settled.Unused != 0 {
		t.Fatalf("concurrent settlement mismatch: %+v", settled)
	}
	lenderSnap, _ := m.Ledger("lender")
	snap := lenderSnap.Snapshot()
	if snap.OwnUsed != 60_000 || snap.ExternalUsed != 40_000 || snap.LentReserved != 0 || snap.Free != 0 {
		t.Fatalf("concurrent lender final mismatch: %+v", snap)
	}
	assertManagerInvariants(t, m)
}

func TestConvergenceScenarioMeetsTwelveSecondSLO(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cfg := DefaultConfig()
	cfg.ReconcileInterval = 10 * time.Millisecond
	cfg.MessageLatency = 20 * time.Millisecond

	report, err := RunConvergence(ctx, cfg, 4, 2_000)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Converged {
		t.Fatalf("not converged: %+v", report)
	}
	if report.Duration > 12*time.Second {
		t.Fatalf("convergence took %s, exceeds 12s", report.Duration)
	}
	if report.NegativeBalances != 0 || report.OversoldAdmissions != 0 || report.MaxAccountSkew != 0 {
		t.Fatalf("convergence accounting violations: %+v", report)
	}
}
