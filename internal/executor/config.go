package executor

import (
	"errors"
	"fmt"
	"time"
)

const (
	// HardRetryDelayLimit is the product-level upper bound for low-priority
	// retry deferral. Configuration may choose a smaller value.
	HardRetryDelayLimit = 20 * time.Second

	defaultWorkers      = 64
	defaultRetryWorkers = 16
)

// BudgetConfig bounds retry amplification. A first-round success earns
// RefillPerSuccess tokens, and every scheduled retry consumes CostPerRetry.
// MaxTokens is the hard cap that prevents the budget from growing forever.
type BudgetConfig struct {
	MaxTokens        float64
	InitialTokens    float64
	RefillPerSuccess float64
	CostPerRetry     float64
}

// Config controls executor capacity, retry isolation and budget limits.
type Config struct {
	// Workers is the total number of execution slots.
	Workers int
	// RetryReserved is the number of slots that retries may monopolize.
	// First-round work always has Workers-RetryReserved slots available.
	RetryReserved int

	FirstQueueSize int
	RetryQueueSize int
	// MaxDelayedRetries bounds the timer heap used by low-priority retries.
	MaxDelayedRetries int

	MaxAttempts    int
	AttemptTimeout time.Duration

	BaseRetryDelay time.Duration
	MaxRetryDelay  time.Duration

	Budget BudgetConfig
}

// DefaultConfig returns a configuration sized for a small service instance.
func DefaultConfig() Config {
	return Config{
		Workers:           defaultWorkers,
		RetryReserved:     defaultRetryWorkers,
		FirstQueueSize:    2048,
		RetryQueueSize:    1024,
		MaxDelayedRetries: 2048,
		MaxAttempts:       6,
		AttemptTimeout:    120 * time.Millisecond,
		BaseRetryDelay:    25 * time.Millisecond,
		MaxRetryDelay:     HardRetryDelayLimit,
		Budget: BudgetConfig{
			MaxTokens:        256,
			InitialTokens:    128,
			RefillPerSuccess: 0.5,
			CostPerRetry:     1,
		},
	}
}

func (c Config) validate() error {
	var errs []error
	if c.Workers <= 0 {
		errs = append(errs, errors.New("workers must be positive"))
	}
	if c.RetryReserved < 0 || c.RetryReserved >= c.Workers {
		errs = append(errs, errors.New("retry reserved slots must be in [0, workers)"))
	}
	if c.MaxAttempts < 1 {
		errs = append(errs, errors.New("max attempts must be at least 1"))
	}
	if c.MaxAttempts > 1 && c.RetryReserved == 0 {
		errs = append(errs, errors.New("retry reserved slots must be positive when retries are enabled"))
	}
	if c.FirstQueueSize <= 0 || c.RetryQueueSize <= 0 || c.MaxDelayedRetries <= 0 {
		errs = append(errs, errors.New("queue and delayed-retry capacities must be positive"))
	}
	if c.AttemptTimeout <= 0 {
		errs = append(errs, errors.New("attempt timeout must be positive"))
	}
	if c.BaseRetryDelay <= 0 {
		errs = append(errs, errors.New("base retry delay must be positive"))
	}
	if c.MaxRetryDelay <= 0 || c.MaxRetryDelay > HardRetryDelayLimit {
		errs = append(errs, fmt.Errorf("max retry delay must be in (0, %s]", HardRetryDelayLimit))
	}
	if c.BaseRetryDelay > c.MaxRetryDelay {
		errs = append(errs, errors.New("base retry delay cannot exceed max retry delay"))
	}
	if c.Budget.MaxTokens <= 0 {
		errs = append(errs, errors.New("budget max tokens must be positive"))
	}
	if c.Budget.InitialTokens < 0 || c.Budget.InitialTokens > c.Budget.MaxTokens {
		errs = append(errs, errors.New("budget initial tokens must be in [0, max tokens]"))
	}
	if c.Budget.RefillPerSuccess < 0 {
		errs = append(errs, errors.New("budget refill must not be negative"))
	}
	if c.Budget.CostPerRetry <= 0 {
		errs = append(errs, errors.New("budget retry cost must be positive"))
	}
	return errors.Join(errs...)
}
