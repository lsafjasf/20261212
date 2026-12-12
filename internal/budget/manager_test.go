package budget

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func testManager(t *testing.T, shares Shares) *Manager {
	t.Helper()
	m, err := New(96<<10, shares)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	return m
}

func mustAcquire(t *testing.T, m *Manager, class Class) *Lease {
	t.Helper()
	lease, err := m.Acquire(class, High, 0)
	if err != nil {
		t.Fatal(err)
	}
	return lease
}

func TestRebalancePinsActiveLease(t *testing.T) {
	m := testManager(t, Shares{1, 0, 0})
	active := mustAcquire(t, m, Compact)

	if _, err := m.Rebalance(Shares{0, 1, 0}); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Acquire(Compact, High, 0); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("compact lease during pinned rebalance: got %v", err)
	}
	if m.Snapshot().UsedBytes != CompactBytes {
		t.Fatal("rebalance changed active usage")
	}

	active.Release()
	standard := mustAcquire(t, m, Standard)
	standard.Release()
}

func TestHighPriorityWinsReleasedCapacity(t *testing.T) {
	m, err := New(8*CompactBytes, Shares{1, 0, 0})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.Close)
	held := make([]*Lease, 0, 8)
	for range 8 {
		held = append(held, mustAcquire(t, m, Compact))
	}

	lowResult := make(chan error, 1)
	go func() {
		lease, err := m.Acquire(Compact, Low, 200*time.Millisecond)
		if lease != nil {
			lease.Release()
		}
		lowResult <- err
	}()
	waitForWaiters(t, m, 1)

	highResult := make(chan *Lease, 1)
	go func() {
		lease, err := m.Acquire(Compact, High, time.Second)
		if err != nil {
			highResult <- nil
			return
		}
		highResult <- lease
	}()
	waitForWaiters(t, m, 2)

	held[0].Release()
	highLease := <-highResult
	if highLease == nil {
		t.Fatal("high priority acquire failed")
	}
	if err := <-lowResult; !errors.Is(err, ErrTimeout) {
		t.Fatalf("low priority should be deferred: got %v", err)
	}
	highLease.Release()
	for _, lease := range held[1:] {
		lease.Release()
	}
}

func waitForWaiters(t *testing.T, m *Manager, want int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		waiters := 0
		for _, class := range m.Snapshot().Classes {
			waiters += class.Waiters
		}
		if waiters >= want {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d waiters", want)
}

func TestConcurrentRebalanceAndRelease(t *testing.T) {
	m := testManager(t, Shares{0.6, 0.3, 0.1})
	var wg sync.WaitGroup
	for worker := range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			class := Class(worker % int(classCount))
			for range 200 {
				lease, err := m.Acquire(class, Normal, 50*time.Millisecond)
				if err == nil {
					time.Sleep(10 * time.Microsecond)
					lease.Release()
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range 200 {
			shares := [][3]float64{{0.2, 0.5, 0.3}, {0.7, 0.2, 0.1}, {0.1, 0.2, 0.7}}[i%3]
			if _, err := m.Rebalance(Shares(shares)); err != nil {
				t.Error(err)
				return
			}
		}
	}()
	wg.Wait()

	snap := m.Snapshot()
	if snap.UsedBytes != 0 {
		t.Fatalf("lease leak: %d bytes still used", snap.UsedBytes)
	}
	if snap.AssignedBytes != snap.BudgetBytes {
		t.Fatalf("partition drifted: assigned=%d budget=%d", snap.AssignedBytes, snap.BudgetBytes)
	}
}
