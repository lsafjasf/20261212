package clock

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testConfig(t *testing.T) Config {
	t.Helper()
	cfg := DefaultConfig()
	cfg.CoarseBucket = 120 * time.Millisecond
	cfg.PreciseBucket = 2 * time.Millisecond
	cfg.BatchSLO = cfg.CoarseBucket
	return cfg
}

func start(t *testing.T, cfg Config) *Scheduler {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func waitEvent(t *testing.T, events <-chan Event) Event {
	t.Helper()
	select {
	case event := <-events:
		return event
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for wakeup")
		return Event{}
	}
}

func TestInteractiveWakeupStaysPreciseInCoarseMode(t *testing.T) {
	cfg := testConfig(t)
	cfg.CoarseBucket = 800 * time.Millisecond
	cfg.BatchSLO = cfg.CoarseBucket
	s := start(t, cfg)

	events := make(chan Event, 1)
	deadline := time.Now().Add(40 * time.Millisecond)
	if _, err := s.Schedule(Request{
		Deadline: deadline,
		Priority: PriorityInteractive,
		Callback: func(event Event) { events <- event },
	}); err != nil {
		t.Fatalf("Schedule: %v", err)
	}

	event := waitEvent(t, events)
	if event.Lateness < 0 || event.Lateness > 20*time.Millisecond {
		t.Fatalf("interactive lateness = %v, want within [0, 20ms]", event.Lateness)
	}
	stats := s.Stats()
	if stats.InteractiveMissed != 0 {
		t.Fatalf("interactive missed = %d, want 0", stats.InteractiveMissed)
	}
}

func TestCoarseBatchWakeupIsDeferredButBounded(t *testing.T) {
	cfg := testConfig(t)
	s := start(t, cfg)

	events := make(chan Event, 1)
	deadline := time.Now().Add(10 * time.Millisecond)
	if _, err := s.Schedule(Request{
		Deadline: deadline,
		Priority: PriorityBatch,
		Callback: func(event Event) { events <- event },
	}); err != nil {
		t.Fatalf("Schedule: %v", err)
	}

	event := waitEvent(t, events)
	if event.Lateness < 0 || event.Lateness > cfg.CoarseBucket {
		t.Fatalf("batch lateness = %v, want within [0, %v]", event.Lateness, cfg.CoarseBucket)
	}
	stats := s.Stats()
	if stats.BatchMissed != 0 {
		t.Fatalf("batch missed = %d, want 0", stats.BatchMissed)
	}
}

func TestRuntimeSwitchReleasesDeferredBatchWork(t *testing.T) {
	cfg := testConfig(t)
	cfg.Mode = ModeCoarse
	cfg.CoarseBucket = 5 * time.Second
	cfg.BatchSLO = cfg.CoarseBucket
	s := start(t, cfg)

	events := make(chan Event, 1)
	deadline := time.Now().Add(80 * time.Millisecond)
	if _, err := s.Schedule(Request{
		Deadline: deadline,
		Priority: PriorityBatch,
		Callback: func(event Event) { events <- event },
	}); err != nil {
		t.Fatalf("Schedule: %v", err)
	}

	time.Sleep(20 * time.Millisecond)
	if err := s.SetMode(ModePrecise); err != nil {
		t.Fatalf("SetMode: %v", err)
	}
	event := waitEvent(t, events)
	if event.Mode != ModePrecise {
		t.Fatalf("dispatch mode = %q, want precise", event.Mode)
	}
	if event.Lateness > 20*time.Millisecond {
		t.Fatalf("post-switch lateness = %v, want <= 20ms", event.Lateness)
	}
	stats := s.Stats()
	if stats.Mode != ModePrecise || stats.ModeSwitches != 1 {
		t.Fatalf("mode stats = mode %q switches %d", stats.Mode, stats.ModeSwitches)
	}
}

func TestMixedWakeupsAreDeliveredExactlyOnce(t *testing.T) {
	cfg := testConfig(t)
	cfg.CoarseBucket = 80 * time.Millisecond
	cfg.BatchSLO = cfg.CoarseBucket
	s := start(t, cfg)

	const count = 600
	events := make(chan Event, count)
	now := time.Now()
	requests := make([]Request, 0, count)
	for i := 0; i < count; i++ {
		priority := PriorityBatch
		if i%3 == 0 {
			priority = PriorityInteractive
		}
		requests = append(requests, Request{
			Deadline: now.Add(time.Duration(5+i%30) * time.Millisecond),
			Priority: priority,
			Callback: func(event Event) { events <- event },
		})
	}
	ids, err := s.ScheduleMany(requests)
	if err != nil {
		t.Fatalf("ScheduleMany: %v", err)
	}
	if len(ids) != count {
		t.Fatalf("ids = %d, want %d", len(ids), count)
	}

	seen := make(map[uint64]bool, count)
	var maxInteractive time.Duration
	for i := 0; i < count; i++ {
		event := waitEvent(t, events)
		if seen[event.ID] {
			t.Fatalf("duplicate dispatch for id %d", event.ID)
		}
		seen[event.ID] = true
		if event.Priority == PriorityInteractive && event.Lateness > maxInteractive {
			maxInteractive = event.Lateness
		}
	}

	if maxInteractive > 20*time.Millisecond {
		t.Fatalf("max interactive lateness = %v, want <= 20ms", maxInteractive)
	}
	stats := s.Stats()
	if stats.Dispatched != count || stats.Pending != 0 {
		t.Fatalf("dispatched = %d pending = %d, want %d and 0", stats.Dispatched, stats.Pending, count)
	}
	if stats.InteractiveMissed != 0 {
		t.Fatalf("interactive missed = %d, want 0", stats.InteractiveMissed)
	}
	if got := stats.WakeupsPerTimer(); got < 1 {
		t.Fatalf("wakeups per timer = %f, want >= 1", got)
	}
}

func TestCancelPendingWakeup(t *testing.T) {
	s := start(t, testConfig(t))
	var called atomic.Bool
	id, err := s.Schedule(Request{
		Deadline: time.Now().Add(100 * time.Millisecond),
		Priority: PriorityBatch,
		Callback: func(Event) { called.Store(true) },
	})
	if err != nil {
		t.Fatalf("Schedule: %v", err)
	}
	if !s.Cancel(id) {
		t.Fatal("Cancel returned false")
	}
	if s.Cancel(id) {
		t.Fatal("second Cancel returned true")
	}
	time.Sleep(150 * time.Millisecond)
	if called.Load() {
		t.Fatal("cancelled callback was invoked")
	}
	stats := s.Stats()
	if stats.Cancelled != 1 || stats.Dispatched != 0 || stats.Pending != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestInteractivePreemptsSaturatedBatchLane(t *testing.T) {
	cfg := DefaultConfig()
	s := start(t, cfg)

	const batchCount = 20_000
	events := make(chan Event, 1)
	now := time.Now()
	requests := make([]Request, 0, batchCount+1)
	for i := 0; i < batchCount; i++ {
		requests = append(requests, Request{
			Deadline: now.Add(-time.Second),
			Priority: PriorityBatch,
		})
	}
	interactiveDeadline := now.Add(30 * time.Millisecond)
	requests = append(requests, Request{
		Deadline: interactiveDeadline,
		Priority: PriorityInteractive,
		Callback: func(event Event) { events <- event },
	})
	if _, err := s.ScheduleMany(requests); err != nil {
		t.Fatalf("ScheduleMany: %v", err)
	}

	event := waitEvent(t, events)
	if event.Lateness > cfg.InteractiveSLO {
		t.Fatalf("interactive lateness under batch load = %v, want <= %v", event.Lateness, cfg.InteractiveSLO)
	}
	stats := s.Stats()
	if stats.InteractiveMissed != 0 {
		t.Fatalf("interactive missed = %d, want 0", stats.InteractiveMissed)
	}
}

func TestCallbackPanicDoesNotStopScheduler(t *testing.T) {
	cfg := testConfig(t)
	cfg.Mode = ModePrecise
	s := start(t, cfg)
	events := make(chan Event, 1)
	if _, err := s.Schedule(Request{
		Deadline: time.Now(),
		Priority: PriorityBatch,
		Callback: func(Event) { panic("boom") },
	}); err != nil {
		t.Fatalf("Schedule panic callback: %v", err)
	}
	if _, err := s.Schedule(Request{
		Deadline: time.Now().Add(5 * time.Millisecond),
		Priority: PriorityInteractive,
		Callback: func(event Event) { events <- event },
	}); err != nil {
		t.Fatalf("Schedule follow-up: %v", err)
	}
	waitEvent(t, events)
	stats := s.Stats()
	if stats.CallbackPanics != 1 || stats.Dispatched != 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

func TestConcurrentProducersAndModeSwitches(t *testing.T) {
	cfg := testConfig(t)
	cfg.CoarseBucket = 80 * time.Millisecond
	cfg.BatchSLO = cfg.CoarseBucket
	s := start(t, cfg)

	const workers = 4
	const perWorker = 500
	const total = workers * perWorker
	var arrived atomic.Int64
	done := make(chan struct{})
	deadline := time.Now().Add(20 * time.Millisecond)

	var producers sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		producers.Add(1)
		go func(worker int) {
			defer producers.Done()
			requests := make([]Request, perWorker)
			for i := range requests {
				priority := PriorityBatch
				if (worker+i)%2 == 0 {
					priority = PriorityInteractive
				}
				requests[i] = Request{
					Deadline: deadline,
					Priority: priority,
					Callback: func(Event) {
						if arrived.Add(1) == total {
							close(done)
						}
					},
				}
			}
			if _, err := s.ScheduleMany(requests); err != nil {
				t.Errorf("ScheduleMany: %v", err)
			}
		}(worker)
	}

	for i := 0; i < 20; i++ {
		mode := ModePrecise
		if i%2 == 0 {
			mode = ModeCoarse
		}
		if err := s.SetMode(mode); err != nil {
			t.Fatalf("SetMode: %v", err)
		}
	}
	producers.Wait()

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for concurrent wakeups")
	}
	stats := s.Stats()
	if stats.Scheduled != total || stats.Dispatched != total || stats.Pending != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}
