package registry

import (
	"context"
	"math/rand"
	"sync"
	"testing"
	"time"
)

const (
	stressGroups    = 2000
	stressPoolSize  = 256
	stressWorkers   = 64
	convergeBound   = 4 * time.Second
	tenantTailBound = 150 * time.Millisecond
	backgroundBound = 6 * time.Second
)

// TestInterleavedHandoverStress interleaves 2000 terminating and pausing
// task groups, swaps the release-confirmation rule mid-run, and asserts:
//   - zero early returns and zero duplicate releases,
//   - handover converges within 4s,
//   - healthy-tenant tail latency stays under 150ms,
//   - background groups are deferred by at most 6s.
func TestInterleavedHandoverStress(t *testing.T) {
	r := NewRegistry(ImmediateRule{})
	for i := 0; i < stressPoolSize; i++ {
		r.AddResource()
	}
	ctx := context.Background()

	stop := make(chan struct{})
	var aux sync.WaitGroup

	// Healthy tenant: steady foreground traffic, sampling op latency.
	for w := 0; w < 4; w++ {
		aux.Add(1)
		go func(id int64) {
			defer aux.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				start := time.Now()
				res := r.Lease(id, Foreground)
				r.Metrics.RecordTenantOp(time.Since(start))
				if res == nil {
					time.Sleep(time.Millisecond)
					continue
				}
				start = time.Now()
				ok := r.OpenHandle(res)
				r.Metrics.RecordTenantOp(time.Since(start))
				if ok {
					r.CloseHandle(res)
				}
				start = time.Now()
				_ = r.Handover(ctx, res)
				r.Metrics.RecordTenantOp(time.Since(start))
			}
		}(int64(-w - 1))
	}

	// Successor acker: acknowledges pending handovers like a takeover would.
	aux.Add(1)
	go func() {
		defer aux.Done()
		for {
			select {
			case <-stop:
				return
			default:
				r.AckPending()
				time.Sleep(time.Millisecond)
			}
		}
	}()

	// Dispatch 2000 interleaved groups through a bounded worker pool.
	jobs := make(chan int, stressGroups)
	var workers sync.WaitGroup
	for w := 0; w < stressWorkers; w++ {
		workers.Add(1)
		go func(seed int64) {
			defer workers.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := range jobs {
				cls := Foreground
				if rng.Intn(10) < 3 {
					cls = Background
				}
				g := r.NewGroup(int64(i+1), cls)
				leased := make([]*Resource, 0, 3)
				for k := 0; k < 1+rng.Intn(3); k++ {
					if res := g.Lease(); res != nil {
						leased = append(leased, res)
					}
				}
				// Hold some buffers open briefly across the handover.
				for _, res := range leased {
					if rng.Intn(2) == 0 && r.OpenHandle(res) {
						go func(res *Resource, d time.Duration) {
							time.Sleep(d)
							r.CloseHandle(res)
						}(res, time.Duration(rng.Intn(4))*time.Millisecond)
					}
				}
				if i%2 == 0 {
					_ = g.Terminate(ctx)
				} else {
					_ = g.Pause(ctx)
				}
				// Adversarial duplicate handover attempts must be rejected.
				for _, res := range leased {
					_ = r.Handover(ctx, res)
				}
			}
		}(int64(w))
	}

	for i := 0; i < stressGroups; i++ {
		jobs <- i
		if i == stressGroups/2 {
			// Swap the release-confirmation rule at runtime, mid-churn.
			r.SwapRule(ClassRule{
				Foreground: AckRule{Timeout: 50 * time.Millisecond, Fallback: ImmediateRule{}},
				Background: DeferredRule{BackgroundDelay: 120 * time.Millisecond},
			})
		}
	}
	close(jobs)
	workers.Wait()

	// Stop the steady-state tenant traffic; remaining in-flight iterations
	// finish their handover before aux.Wait returns.
	close(stop)
	aux.Wait()

	// Convergence: everything must drain within 4s of the last interleave.
	convergeStart := time.Now()
	if !r.WaitIdle(convergeBound) {
		t.Fatal("resource handover did not converge within 4s")
	}
	converged := time.Since(convergeStart)

	snap := r.Metrics.Snapshot()
	t.Logf("handovers=%d rejectedDuplicates=%d converged=%s maxHandover=%s maxBackgroundDefer=%s tenantOps=%d tenantP99=%s",
		snap.Handovers, snap.RejectedDuplicates, converged, snap.MaxHandover,
		snap.MaxBackgroundDefer, snap.TenantOps, snap.TenantP99)

	if snap.EarlyReturns != 0 {
		t.Fatalf("early returns = %d, want 0", snap.EarlyReturns)
	}
	if snap.DuplicateReleases != 0 {
		t.Fatalf("duplicate releases = %d, want 0", snap.DuplicateReleases)
	}
	if snap.MaxHandover >= convergeBound {
		t.Fatalf("max handover %s exceeds 4s bound", snap.MaxHandover)
	}
	if snap.TenantP99 > tenantTailBound {
		t.Fatalf("healthy tenant p99 = %s, exceeds 150ms", snap.TenantP99)
	}
	if snap.MaxBackgroundDefer > backgroundBound {
		t.Fatalf("background deferral %s exceeds 6s bound", snap.MaxBackgroundDefer)
	}
	if snap.MaxBackgroundDefer < 120*time.Millisecond {
		t.Fatalf("background deferral %s below configured 120ms; rule not applied", snap.MaxBackgroundDefer)
	}
}
