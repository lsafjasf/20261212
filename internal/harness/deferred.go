package harness

import (
	"time"

	"allocpools/internal/pool"
)

func runDeferredLarge() DeferResult {
	cfg := pool.Config{
		SmallCapacity:     0,
		LargeCapacity:     1 << 20,
		SmallThreshold:    4096,
		CommittedCapacity: 8 << 20,
	}
	p, err := pool.New(cfg)
	if err != nil {
		return DeferResult{Error: err.Error()}
	}
	defer p.Close()

	first, err := p.Allocate(1<<20, 0)
	if err != nil {
		return DeferResult{Error: err.Error()}
	}

	type outcome struct {
		allocation *pool.Allocation
		err        error
		waited     time.Duration
	}
	done := make(chan outcome, 1)
	go func() {
		start := time.Now()
		allocation, err := p.Allocate(1<<20, pool.DefaultWait)
		done <- outcome{allocation: allocation, err: err, waited: time.Since(start)}
	}()

	time.Sleep(150 * time.Millisecond)
	if err := first.Release(); err != nil {
		return DeferResult{Error: err.Error()}
	}

	select {
	case got := <-done:
		if got.err != nil {
			return DeferResult{WaitedMS: durationMS(got.waited), Error: got.err.Error()}
		}
		_ = got.allocation.Release()
		return DeferResult{Succeeded: true, WaitedMS: durationMS(got.waited)}
	case <-time.After(3 * time.Second):
		return DeferResult{Error: "deferred allocation did not wake within 3s"}
	}
}
