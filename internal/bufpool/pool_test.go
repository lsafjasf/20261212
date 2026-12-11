package bufpool

import (
	"sync"
	"testing"
	"time"
)

func TestTierSwitchAndReclaim(t *testing.T) {
	p := New(32<<20, TierLarge)
	buffers := make([][]byte, 20)
	for i := range buffers {
		buffers[i] = p.Get(1 << 20)
	}
	for _, b := range buffers {
		p.Put(b)
	}
	st := p.Snapshot()
	if st.UsedBytes == 0 {
		t.Fatalf("large tier should retain 1MiB buffers, used=%d", st.UsedBytes)
	}

	if err := p.SetTier(TierSmall); err != nil {
		t.Fatal(err)
	}
	st = p.Snapshot()
	if p.Tier() != TierSmall || st.UsedBytes != 0 {
		t.Fatalf("after switch: tier=%s used=%d, want reclaimed", p.Tier(), st.UsedBytes)
	}

	b := p.Get(1 << 20) // oversize in small tier: still served, never retained
	if cap(b) < 1<<20 {
		t.Fatalf("oversize buffer too small: %d", cap(b))
	}
	usedBefore := p.Snapshot().UsedBytes
	p.Put(b)
	if got := p.Snapshot().UsedBytes; got >= usedBefore {
		t.Fatalf("oversize buffer must return budget: %d >= %d", got, usedBefore)
	}
}

func TestOversizeRequestPanicsBeyondCapacity(t *testing.T) {
	p := New(64*1024, TierSmall)
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic for request beyond pool capacity")
		}
	}()
	_ = p.Get(128 * 1024)
}

func TestUnknownTier(t *testing.T) {
	p := New(1<<20, TierSmall)
	if err := p.SetTier("nope"); err != ErrUnknownTier {
		t.Fatalf("got %v want ErrUnknownTier", err)
	}
}

func TestBudgetBlocksThenUnblocks(t *testing.T) {
	p := New(64*1024, TierSmall)
	hold := p.Get(64 * 1024)

	done := make(chan struct{})
	go func() {
		b := p.Get(4 * 1024)
		p.Put(b)
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("Get must block while budget is exhausted")
	case <-time.After(100 * time.Millisecond):
	}

	p.Put(hold)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Get did not unblock after budget returned")
	}

	st := p.Snapshot()
	if st.Blocked == 0 {
		t.Fatalf("blocked counter not recorded: %+v", st)
	}
}

func TestConcurrentGetPutWithinBudget(t *testing.T) {
	const capBytes = 8 << 20
	p := New(capBytes, TierAdaptive)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 500 {
				b := p.Get(64 * 1024)
				b[0] = 1
				p.Put(b)
			}
		}()
	}
	wg.Wait()
	if st := p.Snapshot(); st.UsedBytes > capBytes {
		t.Fatalf("budget exceeded: %d > %d", st.UsedBytes, capBytes)
	}
}
