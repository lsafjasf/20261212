package executor

import (
	"sync"
	"sync/atomic"
	"testing"
)

func TestBudgetRefillIsCapped(t *testing.T) {
	b := newBudget(BudgetConfig{
		MaxTokens:        2,
		InitialTokens:    1,
		RefillPerSuccess: 5,
		CostPerRetry:     1,
	})

	for i := 0; i < 100; i++ {
		b.OnFirstSuccess()
	}
	if got := b.Tokens(); got != 2 {
		t.Fatalf("tokens grew beyond cap: got %v, want 2", got)
	}
	if !b.TryConsume() || !b.TryConsume() {
		t.Fatal("expected two available retry reservations")
	}
	if b.TryConsume() {
		t.Fatal("budget allowed a retry after exhaustion")
	}
	b.Refund()
	if got := b.Tokens(); got != 1 {
		t.Fatalf("refund produced %v tokens, want 1", got)
	}
}

func TestBudgetConcurrentConsumeNeverExceedsCap(t *testing.T) {
	const capacity = 100
	b := newBudget(BudgetConfig{
		MaxTokens:        capacity,
		InitialTokens:    capacity,
		RefillPerSuccess: 0,
		CostPerRetry:     1,
	})

	var granted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 1000; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if b.TryConsume() {
				granted.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := granted.Load(); got != capacity {
		t.Fatalf("granted %d retries, want exactly %d", got, capacity)
	}
	if got := b.Tokens(); got != 0 {
		t.Fatalf("remaining tokens = %v, want 0", got)
	}
}
