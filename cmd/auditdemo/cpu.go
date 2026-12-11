package main

import (
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"audit-switch/audit"
)

// discardSink never blocks and never allocates beyond the event copy, so
// the CPU comparison isolates engine cost from sink cost.
type discardSink struct{}

func (discardSink) Write(audit.Event) error { return nil }

// simulatedWork stands in for a real request handler: deterministic string
// and hash work that costs a meaningful amount of CPU, so the audit engine's
// marginal cost is measured against a realistic per-request baseline rather
// than a no-op loop.
func simulatedWork(id string) uint32 {
	h := uint32(2166136261)
	for i := 0; i < 2048; i++ {
		h ^= uint32(id[i%len(id)])
		h *= 16777619
	}
	return h
}

// MeasureCPUOverhead runs identical fixed work with and without the audit
// engine and reports the relative CPU-time increase. The 10% CPU budget in
// the SLO refers to this marginal overhead on top of normal request work.
func MeasureCPUOverhead(workers, perWorker int) error {
	mgr := audit.NewManager()
	defer mgr.Close()
	snap, err := policyFor(1).Compile()
	if err != nil {
		return err
	}
	if err := mgr.Publish(snap); err != nil {
		return err
	}
	eng := audit.NewEngine(mgr, discardSink{})

	// Warm up caches and the sync.Pool, then take paired samples so
	// scheduler noise on one run cannot dominate the verdict.
	const rounds = 5
	runPlain(workers, perWorker/8)
	runAudited(eng, workers, perWorker/8)

	samples := make([]float64, rounds)
	var plainTput, auditedTput float64
	for i := 0; i < rounds; i++ {
		// Alternate order each round so a slow background phase cannot
		// systematically penalize one side.
		var plainCPU, auditedCPU time.Duration
		var pt, at float64
		if i%2 == 0 {
			plainCPU, pt = runPlain(workers, perWorker)
			auditedCPU, at = runAudited(eng, workers, perWorker)
		} else {
			auditedCPU, at = runAudited(eng, workers, perWorker)
			plainCPU, pt = runPlain(workers, perWorker)
		}
		samples[i] = float64(auditedCPU-plainCPU) / float64(plainCPU) * 100
		plainTput, auditedTput = pt, at
	}
	sort.Float64s(samples)
	overheadPct := samples[len(samples)/2]
	tputLossPct := (1 - auditedTput/plainTput) * 100

	fmt.Println("================ CPU overhead comparison ================")
	fmt.Printf("work per mode       : %d requests x %d workers (%d rounds, median)\n",
		perWorker, workers, rounds)
	fmt.Printf("plain     throughput: %.0f req/s\n", plainTput)
	fmt.Printf("audited   throughput: %.0f req/s\n", auditedTput)
	fmt.Printf("round samples (%%)   : %.2f\n", samples)
	fmt.Printf("marginal CPU        : %+.2f%% (SLO budget +10%%)\n", overheadPct)
	fmt.Printf("throughput delta    : %+.2f%%\n", -tputLossPct)
	if overheadPct > 10.0 {
		return fmt.Errorf("CPU overhead %.2f%% exceeds 10%% budget", overheadPct)
	}
	fmt.Println("RESULT              : CPU BUDGET PASSED")
	return nil
}

func runPlain(workers, perWorker int) (time.Duration, float64) {
	var wg sync.WaitGroup
	var n atomic.Int64
	var sink atomic.Uint32
	runtime.GC()
	cpu0 := processCPUTime()
	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sum := uint32(0)
			for i := 0; i < perWorker; i++ {
				id := fmt.Sprintf("w%d-%d", w, i)
				sum += simulatedWork(id)
				n.Add(1)
			}
			sink.Store(sum)
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)
	return processCPUTime() - cpu0, float64(n.Load()) / elapsed.Seconds()
}

func runAudited(eng *audit.Engine, workers, perWorker int) (time.Duration, float64) {
	var wg sync.WaitGroup
	var n atomic.Int64
	var sink2 atomic.Uint32
	runtime.GC()
	cpu0 := processCPUTime()
	start := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			sum := uint32(0)
			for i := 0; i < perWorker; i++ {
				req := audit.Request{
					ID: fmt.Sprintf("w%d-%d", w, i), Method: "POST", Path: "/api/orders",
				}
				sum += simulatedWork(req.ID)
				if _, err := eng.AuditRequest(req); err == nil {
					n.Add(1)
				}
			}
			sink2.Store(sum)
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)
	return processCPUTime() - cpu0, float64(n.Load()) / elapsed.Seconds()
}

// processCPUTime returns user+system CPU consumed by this process so far.
func processCPUTime() time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	u := time.Duration(ru.Utime.Sec)*time.Second +
		time.Duration(ru.Utime.Usec)*time.Microsecond
	s := time.Duration(ru.Stime.Sec)*time.Second +
		time.Duration(ru.Stime.Usec)*time.Microsecond
	return u + s
}
