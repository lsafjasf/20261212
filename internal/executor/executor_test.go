package executor

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.Workers = 4
	cfg.RetryReserved = 2
	cfg.FirstQueueSize = 32
	cfg.RetryQueueSize = 32
	cfg.MaxDelayedRetries = 32
	cfg.MaxAttempts = 3
	cfg.AttemptTimeout = 2 * time.Second
	cfg.BaseRetryDelay = time.Millisecond
	cfg.MaxRetryDelay = 5 * time.Millisecond
	cfg.Budget = BudgetConfig{
		MaxTokens:        64,
		InitialTokens:    64,
		RefillPerSuccess: 1,
		CostPerRetry:     1,
	}
	return cfg
}

func startExecutor(t *testing.T, cfg Config) *Executor {
	t.Helper()
	e, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = e.Shutdown(ctx)
	})
	return e
}

func waitFor(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func waitIdle(t *testing.T, e *Executor) Snapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := e.WaitIdle(ctx); err != nil {
		t.Fatalf("WaitIdle: %v snapshot=%+v", err, e.Snapshot())
	}
	return e.Snapshot()
}

func TestTransientFailureRecoversOnRetry(t *testing.T) {
	e := startExecutor(t, testConfig())
	var attempts atomic.Int32
	errTransient := errors.New("transient")

	if err := e.Submit(Task{Run: func(context.Context) error {
		if attempts.Add(1) < 3 {
			return errTransient
		}
		return nil
	}}); err != nil {
		t.Fatalf("Submit: %v", err)
	}

	got := waitIdle(t, e)
	if got.FirstAttempts != 1 || got.FirstFailed != 1 {
		t.Fatalf("first attempt stats = attempts %d failed %d, want 1/1", got.FirstAttempts, got.FirstFailed)
	}
	if got.RetryAttempts != 2 || got.RetryRecovered != 1 {
		t.Fatalf("retry stats = attempts %d recovered %d, want 2/1", got.RetryAttempts, got.RetryRecovered)
	}
	if got.RetrySuccessRate != 1 || got.OverallSuccessRate != 1 {
		t.Fatalf("success rates = retry %v overall %v, want 1/1", got.RetrySuccessRate, got.OverallSuccessRate)
	}
}

func TestRetryBudgetRejectsWhenExhausted(t *testing.T) {
	cfg := testConfig()
	cfg.Budget = BudgetConfig{
		MaxTokens:        1,
		InitialTokens:    0,
		RefillPerSuccess: 0,
		CostPerRetry:     1,
	}
	e := startExecutor(t, cfg)

	run := func(context.Context) error { return errors.New("always fails") }
	for i := 0; i < 5; i++ {
		if err := e.Submit(Task{Run: run}); err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}

	got := waitIdle(t, e)
	if got.RetryAttempts != 0 {
		t.Fatalf("executed %d retries without budget", got.RetryAttempts)
	}
	if got.RetryRejected != 5 {
		t.Fatalf("rejected %d retries, want 5", got.RetryRejected)
	}
	if got.RetrySuccessRate != 0 || got.OverallSuccessRate != 0 {
		t.Fatalf("success rates = retry %v overall %v, want 0/0", got.RetrySuccessRate, got.OverallSuccessRate)
	}
}

func TestRetryDoesNotBlockGuaranteedFirstRoundSlots(t *testing.T) {
	cfg := testConfig()
	cfg.Workers = 3
	cfg.RetryReserved = 1
	cfg.MaxAttempts = 3
	e := startExecutor(t, cfg)

	retryStarted := make(chan struct{})
	releaseRetry := make(chan struct{})
	var retryAttempts atomic.Int32
	if err := e.Submit(Task{Run: func(ctx context.Context) error {
		if retryAttempts.Add(1) == 1 {
			return errors.New("first attempt fails")
		}
		close(retryStarted)
		select {
		case <-releaseRetry:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}); err != nil {
		t.Fatalf("Submit retry task: %v", err)
	}
	select {
	case <-retryStarted:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for retry; snapshot=%+v", e.Snapshot())
	}

	firstStarted := make(chan struct{}, 4)
	releaseFirst := make(chan struct{})
	runFirst := func(ctx context.Context) error {
		firstStarted <- struct{}{}
		select {
		case <-releaseFirst:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for i := 0; i < 4; i++ {
		if err := e.Submit(Task{Run: runFirst}); err != nil {
			t.Fatalf("Submit first task %d: %v", i, err)
		}
	}

	waitFor(t, firstStarted, "first guaranteed slot A")
	waitFor(t, firstStarted, "first guaranteed slot B")
	select {
	case <-firstStarted:
		t.Fatal("third first-round task consumed capacity reserved for the active retry")
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseFirst)
	waitFor(t, firstStarted, "queued first-round task A")
	waitFor(t, firstStarted, "queued first-round task B")
	close(releaseRetry)

	got := waitIdle(t, e)
	if got.FirstSucceeded != 4 || got.RetryRecovered != 1 {
		t.Fatalf("settled first %d retry recovered %d, want 4/1", got.FirstSucceeded, got.RetryRecovered)
	}
}

func TestFirstRoundBorrowsIdleRetrySlots(t *testing.T) {
	cfg := testConfig()
	cfg.Workers = 3
	cfg.RetryReserved = 1
	cfg.MaxAttempts = 1
	e := startExecutor(t, cfg)

	started := make(chan struct{}, 3)
	release := make(chan struct{})
	run := func(ctx context.Context) error {
		started <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	for i := 0; i < 3; i++ {
		if err := e.Submit(Task{Run: run}); err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
	}
	for i := 0; i < 3; i++ {
		waitFor(t, started, "first-round task using the full pool")
	}
	close(release)

	got := waitIdle(t, e)
	if got.FirstSucceeded != 3 {
		t.Fatalf("succeeded %d tasks, want 3", got.FirstSucceeded)
	}
}

func TestFullFirstQueueFailsFast(t *testing.T) {
	cfg := testConfig()
	cfg.Workers = 1
	cfg.RetryReserved = 0
	cfg.MaxAttempts = 1
	cfg.FirstQueueSize = 1
	e := startExecutor(t, cfg)

	started := make(chan struct{})
	release := make(chan struct{})
	run := func(ctx context.Context) error {
		select {
		case started <- struct{}{}:
		default:
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err := e.Submit(Task{Run: run}); err != nil {
		t.Fatalf("Submit running task: %v", err)
	}
	waitFor(t, started, "worker to start")
	if err := e.Submit(Task{Run: run}); err != nil {
		t.Fatalf("Submit queued task: %v", err)
	}

	begin := time.Now()
	err := e.Submit(Task{Run: run})
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("Submit overflow error = %v, want ErrQueueFull", err)
	}
	if elapsed := time.Since(begin); elapsed > 20*time.Millisecond {
		t.Fatalf("queue-full rejection took %v, want immediate", elapsed)
	}
	close(release)

	got := waitIdle(t, e)
	if got.FirstAccepted != 2 || got.FirstRejected != 1 {
		t.Fatalf("accepted %d rejected %d, want 2/1", got.FirstAccepted, got.FirstRejected)
	}
}

func TestPanicIsCountedAsFailure(t *testing.T) {
	cfg := testConfig()
	cfg.MaxAttempts = 1
	cfg.RetryReserved = 0
	e := startExecutor(t, cfg)

	if err := e.Submit(Task{Run: func(context.Context) error {
		panic("boom")
	}}); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	got := waitIdle(t, e)
	if got.FirstExhausted != 1 {
		t.Fatalf("exhausted = %d, want 1", got.FirstExhausted)
	}
}

func TestSubmitAfterClose(t *testing.T) {
	e := startExecutor(t, testConfig())
	e.Close()
	if err := e.Submit(Task{Run: func(context.Context) error { return nil }}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Submit after Close = %v, want ErrClosed", err)
	}
}
