package executor

import "sync"

// Budget is a capped token bucket. It deliberately has no background refill:
// tokens are earned by successful first-round work, which ties retry capacity
// to actual healthy traffic instead of an unbounded retry loop.
type Budget struct {
	mu     sync.Mutex
	tokens float64
	max    float64
	refill float64
	cost   float64
}

func newBudget(cfg BudgetConfig) *Budget {
	return &Budget{
		tokens: cfg.InitialTokens,
		max:    cfg.MaxTokens,
		refill: cfg.RefillPerSuccess,
		cost:   cfg.CostPerRetry,
	}
}

// OnFirstSuccess awards retry budget for a successful first attempt.
func (b *Budget) OnFirstSuccess() {
	b.mu.Lock()
	b.tokens += b.refill
	if b.tokens > b.max {
		b.tokens = b.max
	}
	b.mu.Unlock()
}

// TryConsume reserves budget for one retry attempt.
func (b *Budget) TryConsume() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tokens+1e-9 < b.cost {
		return false
	}
	b.tokens -= b.cost
	return true
}

// Refund returns a reservation that could not be scheduled.
func (b *Budget) Refund() {
	b.mu.Lock()
	b.tokens += b.cost
	if b.tokens > b.max {
		b.tokens = b.max
	}
	b.mu.Unlock()
}

func (b *Budget) Tokens() float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.tokens
}
