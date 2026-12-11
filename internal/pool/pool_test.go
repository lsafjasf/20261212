package pool

import (
	"errors"
	"sync"
	"testing"
	"time"
	"unsafe"
)

func testConfig() Config {
	return Config{
		SmallCapacity:     16 << 20,
		LargeCapacity:     16 << 20,
		SmallThreshold:    64 << 10,
		CommittedCapacity: 32 << 20,
	}
}

func fill(t *testing.T, data []byte, seed byte) {
	t.Helper()
	for i := range data {
		data[i] = byte(int(seed) + i*31)
	}
}

func verify(t *testing.T, data []byte, seed byte) {
	t.Helper()
	for i := range data {
		want := byte(int(seed) + i*31)
		if data[i] != want {
			t.Fatalf("byte mismatch at %d: got %d want %d", i, data[i], want)
		}
	}
}

func TestAllocateReleaseAndReuse(t *testing.T) {
	p, err := New(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	sizes := []int{1, 16, 17, 4096, 65536, 65537, 1 << 20}
	allocs := make([]*Allocation, 0, len(sizes))
	for i, size := range sizes {
		a, err := p.Allocate(size, 0)
		if err != nil {
			t.Fatalf("allocate %d: %v", size, err)
		}
		if len(a.Data) != size {
			t.Fatalf("size=%d got data len %d", size, len(a.Data))
		}
		if uintptr(unsafe.Pointer(&a.Data[0]))%64 != 0 {
			t.Fatalf("allocation %d is not 64-byte aligned", i)
		}
		fill(t, a.Data, byte(i))
		allocs = append(allocs, a)
	}
	for i, a := range allocs {
		verify(t, a.Data, byte(i))
		if err := a.Release(); err != nil {
			t.Fatal(err)
		}
		if err := a.Release(); !errors.Is(err, ErrReleased) {
			t.Fatalf("second release: got %v", err)
		}
	}

	stats := p.Stats()
	if stats.Allocations != uint64(len(sizes)) || stats.Releases != uint64(len(sizes)) {
		t.Fatalf("unexpected counters: %+v", stats)
	}
	if stats.LiveBlocks != 0 || stats.LiveBytes != 0 || stats.GenerationCount != 1 {
		t.Fatalf("unexpected live state: %+v", stats)
	}
}

func TestReconfigureNeverTouchesLiveBytes(t *testing.T) {
	p, err := New(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	allocs := make([]*Allocation, 0, 64)
	for i := 0; i < 64; i++ {
		size := 128 + i*97
		a, err := p.Allocate(size, 0)
		if err != nil {
			t.Fatal(err)
		}
		fill(t, a.Data, byte(i))
		allocs = append(allocs, a)
	}

	first := allocs[0].Generation()
	for i := 0; i < 20; i++ {
		cfg := testConfig()
		if i%2 == 0 {
			cfg.SmallCapacity, cfg.LargeCapacity = 8<<20, 24<<20
		} else {
			cfg.SmallCapacity, cfg.LargeCapacity = 24<<20, 8<<20
		}
		gen, err := p.Reconfigure(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if gen <= first {
			t.Fatalf("generation did not advance: %d <= %d", gen, first)
		}
	}

	for i, a := range allocs {
		verify(t, a.Data, byte(i))
		if a.Generation() != first {
			t.Fatalf("old object generation changed: %d", a.Generation())
		}
	}
	for _, a := range allocs {
		if err := a.Release(); err != nil {
			t.Fatal(err)
		}
	}
	if got := p.Stats().GenerationCount; got != 1 {
		t.Fatalf("retired generations not pruned: %d", got)
	}
}

func TestGenerationSelectionUsesThreshold(t *testing.T) {
	cfg := testConfig()
	cfg.SmallThreshold = 1024
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	small, err := p.Allocate(1024, 0)
	if err != nil {
		t.Fatal(err)
	}
	large, err := p.Allocate(1025, 0)
	if err != nil {
		t.Fatal(err)
	}
	if small.Zone() != ZoneSmall || large.Zone() != ZoneLarge {
		t.Fatalf("unexpected zones: %s %s", small.Zone(), large.Zone())
	}
	_ = small.Release()
	_ = large.Release()
}

func TestLargeAllocationCanWaitForRelease(t *testing.T) {
	cfg := Config{
		SmallCapacity:     0,
		LargeCapacity:     1 << 20,
		SmallThreshold:    4096,
		CommittedCapacity: 8 << 20,
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	first, err := p.Allocate(1<<20, 0)
	if err != nil {
		t.Fatal(err)
	}

	type result struct {
		alloc *Allocation
		err   error
		took  time.Duration
	}
	done := make(chan result, 1)
	go func() {
		start := time.Now()
		a, err := p.Allocate(1<<20, DefaultWait)
		done <- result{alloc: a, err: err, took: time.Since(start)}
	}()

	time.Sleep(120 * time.Millisecond)
	if err := first.Release(); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatalf("deferred allocation failed: %v", got.err)
		}
		if got.took < 100*time.Millisecond || got.took > 2*time.Second {
			t.Fatalf("unexpected defer interval: %s", got.took)
		}
		_ = got.alloc.Release()
	case <-time.After(3 * time.Second):
		t.Fatal("deferred allocation did not wake")
	}
}

func TestCapacityTimeout(t *testing.T) {
	cfg := Config{
		SmallCapacity:     0,
		LargeCapacity:     1 << 20,
		SmallThreshold:    4096,
		CommittedCapacity: 8 << 20,
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	a, err := p.Allocate(1<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = p.Allocate(1<<20, 40*time.Millisecond)
	if !errors.Is(err, ErrCapacity) {
		t.Fatalf("expected capacity error, got %v", err)
	}
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond || elapsed > 500*time.Millisecond {
		t.Fatalf("unexpected timeout duration: %s", elapsed)
	}
	_ = a.Release()
}

func TestConcurrentReleaseAndReconfigure(t *testing.T) {
	p, err := New(testConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	var wg sync.WaitGroup
	for worker := 0; worker < 64; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				a, err := p.Allocate(64+(worker%17)*13, 100*time.Millisecond)
				if err != nil {
					t.Errorf("worker %d: %v", worker, err)
					return
				}
				fill(t, a.Data, byte(worker))
				verify(t, a.Data, byte(worker))
				_ = a.Release()
			}
		}(worker)
	}
	for i := 0; i < 50; i++ {
		cfg := testConfig()
		if i%2 == 0 {
			cfg.SmallCapacity, cfg.LargeCapacity = 12<<20, 20<<20
		} else {
			cfg.SmallCapacity, cfg.LargeCapacity = 20<<20, 12<<20
		}
		if _, err := p.Reconfigure(cfg); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	stats := p.Stats()
	if stats.LiveBlocks != 0 || stats.Failures != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}
