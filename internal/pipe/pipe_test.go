package pipe

import (
	"sync"
	"testing"
	"time"
)

// gateReceiver blocks all writes until release is closed, then records
// the sequence numbers of everything written.
type gateReceiver struct {
	release chan struct{}
	mu      sync.Mutex
	seqs    []uint64
}

func newGateReceiver() *gateReceiver {
	return &gateReceiver{release: make(chan struct{})}
}

func (g *gateReceiver) Write(r *Result) error {
	<-g.release
	g.mu.Lock()
	g.seqs = append(g.seqs, r.Seq)
	g.mu.Unlock()
	return nil
}

func (g *gateReceiver) written() []uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]uint64(nil), g.seqs...)
}

func assertOrdered(t *testing.T, seqs []uint64, want int) {
	t.Helper()
	if len(seqs) != want {
		t.Fatalf("got %d writes, want %d", len(seqs), want)
	}
	for i, s := range seqs {
		if s != uint64(i+1) {
			t.Fatalf("position %d: got seq %d, want %d (duplicate, loss, or reorder)", i, s, i+1)
		}
	}
}

// A sink whose memory quota overflows must spill to disk and still deliver
// every result exactly once, in order.
func TestSpillPreservesOrderExactlyOnce(t *testing.T) {
	dir := t.TempDir()
	rt := NewRouter(32*MaxPayload, dir) // only 32 in-memory slots
	recv := newGateReceiver()
	if err := rt.Register("a", TierHigh, recv); err != nil {
		t.Fatal(err)
	}
	rt.StartRebalancer(10 * time.Millisecond)

	const n = 200
	for i := 0; i < n; i++ {
		if err := rt.Emit("a", make([]byte, 1024)); err != nil {
			t.Fatal(err)
		}
	}
	if rt.Sink("a").Met.Spilled.Load() == 0 {
		t.Fatal("expected spill to engage with a 32-slot budget")
	}
	close(recv.release)
	rt.Close()
	assertOrdered(t, recv.written(), n)
}

// A paused sink must not write anything until resumed, then drain fully.
func TestPauseResume(t *testing.T) {
	dir := t.TempDir()
	rt := NewRouter(64*MaxPayload, dir)
	recv := newGateReceiver()
	close(recv.release) // receiver itself never blocks
	if err := rt.Register("a", TierLow, recv); err != nil {
		t.Fatal(err)
	}
	rt.Sink("a").Pause()

	const n = 100
	for i := 0; i < n; i++ {
		if err := rt.Emit("a", make([]byte, 512)); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	if got := len(recv.written()); got != 0 {
		t.Fatalf("paused sink wrote %d results", got)
	}
	rt.Sink("a").Resume()
	rt.Close()
	assertOrdered(t, recv.written(), n)
}

// The rebalancer must keep every sink at or above the floor, never hand
// out more than the global pool, and pin paused sinks to the floor.
func TestRebalanceInvariants(t *testing.T) {
	dir := t.TempDir()
	const slots = 4096
	rt := NewRouter(slots*MaxPayload, dir)
	fast := newGateReceiver()
	close(fast.release)
	slow := newGateReceiver() // stays blocked
	rt.Register("fast", TierHigh, fast)
	rt.Register("slow", TierHigh, slow)

	for i := 0; i < 500; i++ {
		rt.Emit("fast", make([]byte, 256))
		rt.Emit("slow", make([]byte, 256))
	}
	time.Sleep(50 * time.Millisecond) // let "fast" drain

	for i := 0; i < 5; i++ {
		rt.rebalance(20 * time.Millisecond)
		sum := rt.Sink("fast").Quota() + rt.Sink("slow").Quota()
		if sum > slots {
			t.Fatalf("quotas sum %d exceeds pool %d", sum, slots)
		}
		if rt.Sink("fast").Quota() < rt.floor || rt.Sink("slow").Quota() < rt.floor {
			t.Fatalf("quota below floor: fast=%d slow=%d floor=%d",
				rt.Sink("fast").Quota(), rt.Sink("slow").Quota(), rt.floor)
		}
		time.Sleep(5 * time.Millisecond)
	}

	rt.Sink("slow").Pause()
	rt.rebalance(20 * time.Millisecond)
	if q := rt.Sink("slow").Quota(); q != rt.floor {
		t.Fatalf("paused sink quota = %d, want floor %d", q, rt.floor)
	}

	close(slow.release)
	rt.Close()
	assertOrdered(t, fast.written(), 500)
	assertOrdered(t, slow.written(), 500)
}

// Concurrent producers across receivers: exactly-once, ordered, complete.
func TestConcurrentCompleteness(t *testing.T) {
	dir := t.TempDir()
	rt := NewRouter(1024*MaxPayload, dir)
	rt.StartRebalancer(10 * time.Millisecond)

	names := []string{"a", "b", "c"}
	recvs := map[string]*gateReceiver{}
	for _, n := range names {
		recvs[n] = newGateReceiver()
		close(recvs[n].release)
		rt.Register(n, TierHigh, recvs[n])
	}

	const per = 500
	var wg sync.WaitGroup
	for _, n := range names {
		wg.Add(1)
		go func(name string) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if err := rt.Emit(name, make([]byte, 1024)); err != nil {
					t.Error(err)
				}
			}
		}(n)
	}
	wg.Wait()
	rt.Close()
	for _, n := range names {
		assertOrdered(t, recvs[n].written(), per)
	}
}

// The budget must never allow more than its capacity, and must track peak.
func TestBudgetCap(t *testing.T) {
	b := NewBudget(10 * MaxPayload)
	if !b.Acquire(10) {
		t.Fatal("acquire within capacity failed")
	}
	if b.Acquire(1) {
		t.Fatal("acquire beyond capacity succeeded")
	}
	if b.PeakBytes() != 10*MaxPayload {
		t.Fatalf("peak = %d, want %d", b.PeakBytes(), 10*MaxPayload)
	}
	b.Release(4)
	if b.InUse() != 6 {
		t.Fatalf("in-use = %d, want 6", b.InUse())
	}
}
