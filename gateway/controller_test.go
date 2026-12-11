package gateway

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func smallConfig() Config {
	cfg := DefaultConfig()
	cfg.MaxConcurrent = 12
	cfg.HandshakeBudgetBytes = 16 << 20
	cfg.HandshakeBufferBytes = 64 << 10
	cfg.QueueEntryBytes = 4 << 10
	cfg.Mode = ModeAdaptive
	return cfg
}

func TestAcquireReservesAndReleasesBuffer(t *testing.T) {
	cfg := smallConfig()
	controller, err := NewController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := controller.Acquire(context.Background(), TierPremium)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := controller.Snapshot()
	if snapshot.Active != 1 || snapshot.BufferBytes != cfg.HandshakeBufferBytes {
		t.Fatalf("unexpected reservation: active=%d buffer=%d", snapshot.Active, snapshot.BufferBytes)
	}
	lease.Release(35*time.Millisecond, true)
	snapshot = controller.Snapshot()
	if snapshot.Active != 0 || snapshot.BufferBytes != 0 {
		t.Fatalf("reservation leaked: active=%d buffer=%d", snapshot.Active, snapshot.BufferBytes)
	}
	if snapshot.PeakBuffer != cfg.HandshakeBufferBytes {
		t.Fatalf("peak=%d, want %d", snapshot.PeakBuffer, cfg.HandshakeBufferBytes)
	}
	if snapshot.Tiers[TierPremium].Completed != 1 {
		t.Fatalf("completed=%d", snapshot.Tiers[TierPremium].Completed)
	}
}

func TestQueuedLowTierHandshakeTimesOut(t *testing.T) {
	cfg := smallConfig()
	cfg.MaxConcurrent = 3
	policy := cfg.Tiers[TierLow]
	policy.QueueTimeout = 40 * time.Millisecond
	cfg.Tiers[TierLow] = policy
	controller, err := NewController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	held, err := controller.Acquire(context.Background(), TierLow)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release(time.Millisecond, true)

	started := time.Now()
	_, err = controller.Acquire(context.Background(), TierLow)
	if !errors.Is(err, ErrQueueTimeout) {
		t.Fatalf("got %v, want queue timeout", err)
	}
	if elapsed := time.Since(started); elapsed < 35*time.Millisecond {
		t.Fatalf("timed out too early: %s", elapsed)
	}
	snapshot := controller.Snapshot()
	if snapshot.Tiers[TierLow].QueueTimedOut != 1 {
		t.Fatalf("queue timeout stat=%d", snapshot.Tiers[TierLow].QueueTimedOut)
	}
}

func TestMemoryBudgetIsHardCap(t *testing.T) {
	cfg := smallConfig()
	cfg.MaxConcurrent = 3
	cfg.HandshakeBudgetBytes = 3 * cfg.HandshakeBufferBytes
	controller, err := NewController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	first, err := controller.Acquire(context.Background(), TierPremium)
	if err != nil {
		t.Fatal(err)
	}
	second, err := controller.Acquire(context.Background(), TierStandard)
	if err != nil {
		first.Release(time.Millisecond, true)
		t.Fatal(err)
	}
	third, err := controller.Acquire(context.Background(), TierLow)
	if err != nil {
		first.Release(time.Millisecond, true)
		second.Release(time.Millisecond, true)
		t.Fatal(err)
	}
	_, err = controller.Acquire(context.Background(), TierLow)
	if !errors.Is(err, ErrMemoryBudget) {
		t.Fatalf("got %v, want memory budget error", err)
	}
	snapshot := controller.Snapshot()
	if snapshot.PeakBuffer > cfg.HandshakeBudgetBytes {
		t.Fatalf("peak=%d exceeds budget=%d", snapshot.PeakBuffer, cfg.HandshakeBudgetBytes)
	}
	first.Release(time.Millisecond, true)
	second.Release(time.Millisecond, true)
	third.Release(time.Millisecond, true)
}

func TestReconfigureDoesNotRevokeAdmittedLease(t *testing.T) {
	cfg := smallConfig()
	controller, err := NewController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := controller.Acquire(context.Background(), TierPremium)
	if err != nil {
		t.Fatal(err)
	}
	before := controller.Snapshot()
	if err := controller.Reconfigure(ModeAdaptive, cfg.Tiers); err != nil {
		t.Fatal(err)
	}
	after := controller.Snapshot()
	if after.Active != before.Active || after.BufferBytes != before.BufferBytes {
		t.Fatalf("reconfigure changed in-flight lease: before=%+v after=%+v", before, after)
	}
	if after.PolicyEpoch <= before.PolicyEpoch {
		t.Fatal("policy epoch did not advance")
	}
	lease.Release(20*time.Millisecond, true)
	if controller.Snapshot().Active != 0 {
		t.Fatal("lease could not be released after reconfigure")
	}
}

func TestConcurrentModeSwitches(t *testing.T) {
	cfg := smallConfig()
	controller, err := NewController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			mode := ModeFixed
			if i%2 == 0 {
				mode = ModeAdaptive
			}
			if err := controller.SetMode(mode); err != nil {
				errs <- err
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if controller.Snapshot().PolicyEpoch < 17 {
		t.Fatal("mode switches did not publish distinct policy epochs")
	}
}

func TestConcurrentAdmissionHonorsCapacity(t *testing.T) {
	cfg := smallConfig()
	cfg.MaxConcurrent = 4
	controller, err := NewController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const workers = 40
	var current atomic.Int64
	var maximum atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			lease, err := controller.Acquire(ctx, TierPremium)
			if err != nil {
				errs <- err
				return
			}
			active := current.Add(1)
			for {
				seen := maximum.Load()
				if active <= seen || maximum.CompareAndSwap(seen, active) {
					break
				}
			}
			time.Sleep(2 * time.Millisecond)
			current.Add(-1)
			lease.Release(2*time.Millisecond, true)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if maximum.Load() > 4 {
		t.Fatalf("observed %d concurrent leases, capacity is 4", maximum.Load())
	}
	if controller.Snapshot().Active != 0 {
		t.Fatal("active leases leaked")
	}
}

func TestCloseDrainsQueueButLeaseRemainsValid(t *testing.T) {
	cfg := smallConfig()
	cfg.MaxConcurrent = 1
	cfg.HandshakeBudgetBytes = 2 << 20
	controller, err := NewController(cfg)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := controller.Acquire(context.Background(), TierPremium)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := controller.Acquire(context.Background(), TierLow)
		result <- err
	}()
	time.Sleep(10 * time.Millisecond)
	controller.Close()
	select {
	case err := <-result:
		if !errors.Is(err, ErrControllerClosed) {
			t.Fatalf("got %v, want closed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("queued waiter was not released")
	}
	if controller.Snapshot().Active != 1 {
		t.Fatal("Close revoked an admitted lease")
	}
	lease.Release(10*time.Millisecond, true)
	if controller.Snapshot().Active != 0 {
		t.Fatal("admitted lease did not release after Close")
	}
}
