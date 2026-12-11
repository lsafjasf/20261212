package audit

import (
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkAuditRequest measures the full acquire/evaluate/record/release
// cycle on the hot path.
func BenchmarkAuditRequest(b *testing.B) {
	mgr := NewManager()
	defer mgr.Close()
	sink := NewMemorySink(b.N + 1024)
	eng := NewEngine(mgr, sink)
	if err := mgr.Publish(mustCompile(b, fullPolicy(1))); err != nil {
		b.Fatal(err)
	}
	req := Request{ID: "bench", Method: "GET", Path: "/api/thing"}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req.ID = idFor(i)
		if _, err := eng.AuditRequest(req); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkAcquireRelease measures just the version pinning overhead.
func BenchmarkAcquireRelease(b *testing.B) {
	mgr := NewManager()
	defer mgr.Close()
	if err := mgr.Publish(mustCompile(b, fullPolicy(1))); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		scope, err := mgr.Acquire()
		if err != nil {
			b.Fatal(err)
		}
		scope.Release()
	}
}

// BenchmarkSwitchUnderLoad alternates policy versions while every P spins on
// requests; the reported switch latency drives the 2s switch SLO check.
func BenchmarkSwitchUnderLoad(b *testing.B) {
	mgr := NewManager()
	defer mgr.Close()
	eng := NewEngine(mgr, noSink{})
	if err := mgr.Publish(mustCompile(b, fullPolicy(1))); err != nil {
		b.Fatal(err)
	}

	var stop atomic.Bool
	loadDone := make(chan struct{})
	go func() {
		defer close(loadDone)
		i := int64(0)
		for !stop.Load() {
			req := Request{ID: idFor(int(atomic.AddInt64(&i, 1))), Method: "GET", Path: "/api/x"}
			if _, err := eng.AuditRequest(req); err != nil {
				return
			}
		}
	}()

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		if err := mgr.Switch(mustCompile(b, fullPolicy(int64(n+2)))); err != nil {
			b.Fatal(err)
		}
		if mgr.LastSwitchLatency() > 2*time.Second {
			b.Fatalf("switch exceeded 2s SLO: %s", mgr.LastSwitchLatency())
		}
	}
	b.StopTimer()
	stop.Store(true)
	<-loadDone
}

// noSink discards events without channel contention so the benchmark isolates
// the engine's own cost.
type noSink struct{}

func (noSink) Write(Event) error { return nil }

func BenchmarkAuditRequestNoSink(b *testing.B) {
	mgr := NewManager()
	defer mgr.Close()
	eng := NewEngine(mgr, noSink{})
	if err := mgr.Publish(mustCompile(b, fullPolicy(1))); err != nil {
		b.Fatal(err)
	}
	req := Request{ID: "bench", Method: "GET", Path: "/api/thing"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req.ID = idFor(i)
		if _, err := eng.AuditRequest(req); err != nil {
			b.Fatal(err)
		}
	}
}

func idFor(i int) string {
	return "req-" + strconv.Itoa(i)
}
