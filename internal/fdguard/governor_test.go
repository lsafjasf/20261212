package fdguard

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func fixedCount(count int) func() (int, error) {
	return func() (int, error) { return count, nil }
}

func testOpener(t *testing.T) func() (*os.File, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "payload")
	if err := os.WriteFile(path, []byte("payload"), 0o600); err != nil {
		t.Fatal(err)
	}
	return func() (*os.File, error) { return os.Open(path) }
}

func openForTest(t *testing.T, g *Governor, priority Priority) *Lease {
	t.Helper()
	lease, err := g.OpenFile(context.Background(), priority, testOpener(t))
	if err != nil {
		t.Fatalf("open %v: %v", priority, err)
	}
	return lease
}

func TestBaselineAndCapNeverExceedTwentyPercent(t *testing.T) {
	g, err := New(Options{
		BaselineFDs: 100,
		MaxRatio:    1.2,
		FDCount:     fixedCount(40),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	stats := g.Stats()
	if stats.BaselineFDs != 100 {
		t.Fatalf("baseline = %d, want 100", stats.BaselineFDs)
	}
	if stats.CapFDs != 120 {
		t.Fatalf("cap = %d, want 120", stats.CapFDs)
	}
	if stats.CapRatio > 1.2 {
		t.Fatalf("cap ratio = %v", stats.CapRatio)
	}
}

func TestDerivedBaselineCreatesRequestedHeadroom(t *testing.T) {
	g, err := New(Options{
		MinHeadroom: 100,
		MaxRatio:    1.2,
		FDCount:     fixedCount(12),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	stats := g.Stats()
	if stats.CapFDs-stats.BaselineFDs != 100 {
		t.Fatalf("headroom = %d, want 100", stats.CapFDs-stats.BaselineFDs)
	}
	if stats.CapRatio > 1.2 {
		t.Fatalf("cap ratio = %v", stats.CapRatio)
	}
}

func TestDefaultDerivedCapacityIsExact(t *testing.T) {
	g, err := New(Options{FDCount: fixedCount(12)})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	stats := g.Stats()
	if stats.BaselineFDs != 1280 || stats.CapFDs != 1536 {
		t.Fatalf("baseline=%d cap=%d, want 1280/1536", stats.BaselineFDs, stats.CapFDs)
	}
}

func TestLowPriorityCannotConsumeHealthyReserve(t *testing.T) {
	g, err := New(Options{
		BaselineFDs:     50,
		MaxRatio:        1.2,
		HighReserve:     2,
		LowPriorityWait: 40 * time.Millisecond,
		FDCount:         fixedCount(50),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	opener := testOpener(t)

	var leases []*Lease
	for {
		lease, openErr := g.OpenFile(context.Background(), PriorityLow, opener)
		if errors.Is(openErr, ErrDeferred) {
			break
		}
		if openErr != nil {
			t.Fatal(openErr)
		}
		leases = append(leases, lease)
	}
	for i := 0; i < 2; i++ {
		leases = append(leases, openForTest(t, g, PriorityHigh))
	}
	stats := g.Stats()
	if stats.EstimatedFDs > stats.CapFDs {
		t.Fatalf("estimated %d exceeds cap %d", stats.EstimatedFDs, stats.CapFDs)
	}
	if _, err := g.OpenFile(context.Background(), PriorityHigh, opener); !errors.Is(err, ErrPressure) {
		t.Fatalf("third high-priority open error = %v, want ErrPressure", err)
	}
	if _, err := g.OpenFile(context.Background(), PriorityLow, opener); !errors.Is(err, ErrDeferred) {
		t.Fatalf("low-priority open error = %v, want ErrDeferred", err)
	}
	for _, lease := range leases {
		_ = lease.Close()
	}
}

func TestHealthyOpenBypassesQueuedLowPriorityWork(t *testing.T) {
	g, err := New(Options{
		BaselineFDs:      50,
		MaxRatio:         1.2,
		HighReserve:      2,
		LowPriorityWait:  300 * time.Millisecond,
		HighPriorityWait: time.Second,
		FDCount:          fixedCount(50),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	opener := testOpener(t)

	var held []*Lease
	for {
		lease, openErr := g.OpenFile(context.Background(), PriorityLow, opener)
		if errors.Is(openErr, ErrDeferred) {
			break
		}
		if openErr != nil {
			t.Fatal(openErr)
		}
		held = append(held, lease)
	}

	var wg sync.WaitGroup
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lease, openErr := g.OpenFile(context.Background(), PriorityLow, opener)
			if openErr == nil {
				_ = lease.Close()
			}
		}()
	}
	time.Sleep(20 * time.Millisecond)

	started := time.Now()
	high, err := g.OpenFile(context.Background(), PriorityHigh, opener)
	elapsed := time.Since(started)
	if err != nil {
		t.Fatalf("healthy open: %v", err)
	}
	if elapsed > 120*time.Millisecond {
		t.Fatalf("healthy open took %v", elapsed)
	}
	_ = high.Close()
	for _, lease := range held {
		_ = lease.Close()
	}
	wg.Wait()
}

func TestQueuedWorkNeverReclaimsOpenLease(t *testing.T) {
	g, err := New(Options{
		BaselineFDs:     50,
		MaxRatio:        1.2,
		HighReserve:     2,
		LowPriorityWait: 30 * time.Millisecond,
		FDCount:         fixedCount(50),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	opener := testOpener(t)

	var leases []*Lease
	for {
		lease, openErr := g.OpenFile(context.Background(), PriorityLow, opener)
		if errors.Is(openErr, ErrDeferred) {
			break
		}
		if openErr != nil {
			t.Fatal(openErr)
		}
		leases = append(leases, lease)
	}
	if len(leases) == 0 {
		t.Fatal("expected an open low-priority lease")
	}
	first := leases[0]
	buf := make([]byte, len("payload"))
	if _, err := first.Read(buf); err != nil {
		t.Fatal(err)
	}
	high, err := g.OpenFile(context.Background(), PriorityHigh, opener)
	if err != nil {
		t.Fatal(err)
	}
	_ = high.Close()
	if _, err := first.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Read(buf); err != nil {
		t.Fatalf("open lease was reclaimed: %v", err)
	}
	for _, lease := range leases {
		_ = lease.Close()
	}
}

func TestConcurrentPeakStaysWithinCap(t *testing.T) {
	g, err := New(Options{
		BaselineFDs:      100,
		MaxRatio:         1.2,
		HighReserve:      4,
		HighPriorityWait: 3 * time.Second,
		FDCount:          fixedCount(100),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	opener := testOpener(t)

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lease, openErr := g.OpenFile(context.Background(), PriorityHigh, opener)
			if openErr != nil {
				t.Errorf("open: %v", openErr)
				return
			}
			time.Sleep(time.Millisecond)
			_ = lease.Close()
		}()
	}
	wg.Wait()
	stats := g.Stats()
	if stats.PeakFDs > stats.CapFDs {
		t.Fatalf("peak %d exceeds cap %d", stats.PeakFDs, stats.CapFDs)
	}
	if stats.HandlesInUse != 0 {
		t.Fatalf("handles in use = %d after close", stats.HandlesInUse)
	}
}

func TestConnectionBudgetReservesFileHeadroom(t *testing.T) {
	g, err := New(Options{
		BaselineFDs:    10,
		MaxRatio:       1.2,
		MaxConnections: 2,
		FDCount:        fixedCount(10),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	ctx := context.Background()
	if err := g.AcquireConnection(ctx); err != nil {
		t.Fatal(err)
	}
	if err := g.AcquireConnection(ctx); err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Millisecond)
	defer cancel()
	if err := g.AcquireConnection(waitCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("third connection error = %v", err)
	}
	g.ReleaseConnection()
	if err := g.AcquireConnection(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestLowPriorityFastDefersNearConnectionLimit(t *testing.T) {
	g, err := New(Options{
		BaselineFDs:    10,
		MaxRatio:       1.2,
		MaxConnections: 2,
		FDCount:        fixedCount(10),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if g.LowPriorityShouldDefer() {
		t.Fatal("unexpected deferral without connection pressure")
	}
	ctx := context.Background()
	if err := g.AcquireConnection(ctx); err != nil {
		t.Fatal(err)
	}
	if err := g.AcquireConnection(ctx); err != nil {
		t.Fatal(err)
	}
	if !g.LowPriorityShouldDefer() {
		t.Fatal("expected deferral near the connection limit")
	}
	g.ReleaseConnection()
	g.ReleaseConnection()
	if g.LowPriorityShouldDefer() {
		t.Fatal("deferral should stop after connections are released")
	}
}

func TestLeaseCloseIsIdempotent(t *testing.T) {
	g, err := New(Options{BaselineFDs: 20, FDCount: fixedCount(20)})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	lease := openForTest(t, g, PriorityHigh)
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if err := lease.Close(); err != nil {
		t.Fatal(err)
	}
	if got := g.Stats().HandlesInUse; got != 0 {
		t.Fatalf("handles in use = %d", got)
	}
}

func TestFailedOpenerReleasesReservation(t *testing.T) {
	g, err := New(Options{BaselineFDs: 20, FDCount: fixedCount(20)})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	openErr := errors.New("open failed")
	_, err = g.OpenFile(context.Background(), PriorityHigh, func() (*os.File, error) {
		return nil, openErr
	})
	if !errors.Is(err, openErr) {
		t.Fatalf("error = %v", err)
	}
	stats := g.Stats()
	if stats.Opening != 0 || stats.HighFailures != 1 || stats.HandlesInUse != 0 {
		t.Fatalf("unexpected stats after failed open: %+v", stats)
	}
	lease := openForTest(t, g, PriorityHigh)
	_ = lease.Close()
}
