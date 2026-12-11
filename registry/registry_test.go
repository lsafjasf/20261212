package registry

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestOpenBufferNotReclaimed(t *testing.T) {
	r := NewRegistry(ImmediateRule{})
	r.AddResource()
	g := r.NewGroup(1, Foreground)
	res := g.Lease()
	if res == nil {
		t.Fatal("lease failed")
	}
	if !r.OpenHandle(res) {
		t.Fatal("open handle failed")
	}

	done := make(chan struct{})
	go func() {
		_ = g.Terminate(context.Background())
		close(done)
	}()

	// While the buffer is open the resource must stay in handover.
	time.Sleep(100 * time.Millisecond)
	if s := res.State(); s != StateHandover {
		t.Fatalf("resource reclaimed while buffer open: state=%s", s)
	}
	select {
	case <-done:
		t.Fatal("handover completed while buffer open")
	default:
	}

	r.CloseHandle(res)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handover did not complete after buffer closed")
	}
	if s := res.State(); s != StateIdle {
		t.Fatalf("resource not returned to pool: state=%s", s)
	}
	snap := r.Metrics.Snapshot()
	if snap.EarlyReturns != 0 {
		t.Fatalf("early returns = %d, want 0", snap.EarlyReturns)
	}
}

func TestDuplicateHandoverRejected(t *testing.T) {
	r := NewRegistry(ImmediateRule{})
	r.AddResource()
	g := r.NewGroup(1, Foreground)
	res := g.Lease()
	if res == nil {
		t.Fatal("lease failed")
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = r.Handover(context.Background(), res)
		}()
	}
	wg.Wait()

	snap := r.Metrics.Snapshot()
	if snap.DuplicateReleases != 0 {
		t.Fatalf("duplicate releases = %d, want 0", snap.DuplicateReleases)
	}
	if snap.Handovers != 1 {
		t.Fatalf("handovers = %d, want exactly 1", snap.Handovers)
	}
	if snap.RejectedDuplicates == 0 {
		t.Fatal("expected duplicate attempts to be rejected")
	}
}

func TestRuntimeRuleSwap(t *testing.T) {
	r := NewRegistry(ImmediateRule{})
	for i := 0; i < 8; i++ {
		r.AddResource()
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		rules := []ReleaseRule{
			ImmediateRule{},
			DeferredRule{ForegroundDelay: time.Millisecond},
			AckRule{Timeout: 5 * time.Millisecond},
			ClassRule{Foreground: ImmediateRule{}, Background: DeferredRule{BackgroundDelay: time.Millisecond}},
		}
		i := 0
		for {
			select {
			case <-stop:
				return
			default:
				r.SwapRule(rules[i%len(rules)])
				i++
			}
		}
	}()

	for i := 0; i < 200; i++ {
		g := r.NewGroup(int64(i+1), GroupClass(i%2))
		res := g.Lease()
		if res == nil {
			continue
		}
		go r.Ack(res)
		if i%2 == 0 {
			_ = g.Terminate(context.Background())
		} else {
			_ = g.Pause(context.Background())
		}
	}
	close(stop)
	wg.Wait()

	if !r.WaitIdle(4 * time.Second) {
		t.Fatal("pool did not converge after runtime rule swaps")
	}
	snap := r.Metrics.Snapshot()
	if snap.EarlyReturns != 0 || snap.DuplicateReleases != 0 {
		t.Fatalf("invariants violated: early=%d dup=%d", snap.EarlyReturns, snap.DuplicateReleases)
	}
}

func TestAckRuleWaitsForSuccessor(t *testing.T) {
	r := NewRegistry(AckRule{Timeout: 2 * time.Second})
	r.AddResource()
	g := r.NewGroup(1, Foreground)
	res := g.Lease()
	if res == nil {
		t.Fatal("lease failed")
	}

	done := make(chan struct{})
	go func() {
		_ = g.Terminate(context.Background())
		close(done)
	}()

	time.Sleep(100 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("handover completed without successor ack")
	default:
	}
	r.Ack(res)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handover did not complete after ack")
	}
}

func TestPausedGroupHandsOverIndependently(t *testing.T) {
	r := NewRegistry(ImmediateRule{})
	r.AddResource()
	r.AddResource()
	pausing := r.NewGroup(1, Foreground)
	terminating := r.NewGroup(2, Foreground)
	resA := pausing.Lease()
	resB := terminating.Lease()
	if resA == nil || resB == nil {
		t.Fatal("lease failed")
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); _ = pausing.Pause(context.Background()) }()
	go func() { defer wg.Done(); _ = terminating.Terminate(context.Background()) }()
	wg.Wait()

	if resA.State() != StateIdle || resB.State() != StateIdle {
		t.Fatalf("handover incomplete: A=%s B=%s", resA.State(), resB.State())
	}
	snap := r.Metrics.Snapshot()
	if snap.Handovers != 2 {
		t.Fatalf("handovers = %d, want 2", snap.Handovers)
	}
}
