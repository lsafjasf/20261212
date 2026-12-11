package main

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"audit-switch/audit"
)

// histogram is a lock-free-ish latency histogram keyed by microsecond
// buckets (power-of-two spacing), enough to derive p99/p999 precisely.
type histogram struct {
	buckets []atomic.Int64
}

func newHistogram(maxUS int) *histogram {
	return &histogram{buckets: make([]atomic.Int64, nextPow2(maxUS)+1)}
}

func nextPow2(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}

func (h *histogram) record(d time.Duration) {
	us := int(d.Microseconds())
	if us < 0 {
		us = 0
	}
	if us >= len(h.buckets) {
		us = len(h.buckets) - 1
	}
	h.buckets[us].Add(1)
}

func (h *histogram) percentile(p float64) time.Duration {
	total := int64(0)
	for i := range h.buckets {
		total += h.buckets[i].Load()
	}
	if total == 0 {
		return 0
	}
	rank := int64(mathCeil(float64(total) * p))
	seen := int64(0)
	for i := range h.buckets {
		seen += h.buckets[i].Load()
		if seen >= rank {
			return time.Duration(i) * time.Microsecond
		}
	}
	return time.Duration(len(h.buckets)-1) * time.Microsecond
}

func mathCeil(x float64) int64 {
	// local wrapper to keep imports grouped in main.go-free file
	return int64(x + 0.999999999)
}

func run(cfg config) error {
	mgr := audit.NewManager()
	defer mgr.Close()
	sink := newVerifyingSink()
	eng := audit.NewEngine(mgr, sink)

	first, err := policyFor(1).Compile()
	if err != nil {
		return err
	}
	if err := mgr.Publish(first); err != nil {
		return err
	}

	hist := newHistogram(10_000) // up to 10ms observed window
	var (
		completed atomic.Int64
		reqErrors atomic.Int64
		maxSwitch atomic.Int64
	)

	// Switcher: publish fresh versions at a steady pace until the load
	// generators finish, recording the worst observed switch latency.
	switchDone := make(chan struct{})
	go func() {
		defer close(switchDone)
		v := int64(2)
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for n := 0; n < cfg.switches; n++ {
			snap, err := policyFor(v).Compile()
			if err != nil {
				return
			}
			if err := mgr.Switch(snap); err != nil {
				return
			}
			if d := mgr.LastSwitchLatency().Nanoseconds(); d > maxSwitch.Load() {
				maxSwitch.Store(d)
			}
			v++
			<-tick.C
		}
	}()

	// Load generators.
	start := time.Now()
	var wg sync.WaitGroup
	perWorker := cfg.requests / cfg.workers
	for w := 0; w < cfg.workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				req := audit.Request{
					ID:     fmt.Sprintf("w%d-%d", w, i),
					Method: "POST",
					Path:   "/api/orders",
				}
				t0 := time.Now()
				_, err := eng.AuditRequest(req)
				hist.record(time.Since(t0))
				if err != nil {
					reqErrors.Add(1)
				} else {
					completed.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)
	<-switchDone

	return report(cfg, mgr, sink, hist, completed.Load(), reqErrors.Load(),
		time.Duration(maxSwitch.Load()), elapsed)
}

func report(cfg config, mgr *audit.Manager, sink *verifyingSink,
	hist *histogram, completed, reqErrors int64,
	maxSwitch, elapsed time.Duration) error {

	ms := mgr.Metrics()
	total := completed + reqErrors
	errPPM := int64(0)
	if total > 0 {
		errPPM = reqErrors * 1_000_000 / total
	}

	rules := make([]string, 0, len(sink.byRule))
	for k := range sink.byRule {
		rules = append(rules, k)
	}
	sort.Strings(rules)

	fmt.Println("================ audit switch SLO report ================")
	fmt.Printf("requests total      : %d (workers=%d)\n", total, cfg.workers)
	fmt.Printf("duration            : %s (%.0f req/s)\n", elapsed,
		float64(total)/elapsed.Seconds())
	fmt.Printf("policy versions seen: %d\n", len(rules))
	fmt.Printf("events recorded     : %d  expected: %d\n", sink.total, completed)
	fmt.Printf("wrong records       : %d\n", sink.failed)
	fmt.Printf("engine errors       : evaluated=%d recorded=%d writeErr=%d errors=%d\n",
		ms.Evaluated, ms.Recorded, ms.WriteErrors, ms.Errors)
	fmt.Printf("request errors      : %d (%.5f%%, %d ppm; SLO <%d ppm)\n",
		reqErrors, float64(errPPM)/10000.0, errPPM, cfg.sloErrPPM)
	fmt.Printf("switch max latency  : %s (SLO %s)\n", maxSwitch, cfg.sloSwitch)
	fmt.Printf("audit p50/p95/p99   : %s / %s / %s (SLO p99 %s)\n",
		hist.percentile(0.50), hist.percentile(0.95),
		hist.percentile(0.99), cfg.sloP99)

	var failures []string
	if sink.total != completed {
		failures = append(failures,
			fmt.Sprintf("missed records: %d vs %d", sink.total, completed))
	}
	if sink.failed != 0 {
		failures = append(failures, fmt.Sprintf("wrong records: %d", sink.failed))
	}
	if errPPM >= cfg.sloErrPPM {
		failures = append(failures, fmt.Sprintf("error rate %d ppm >= %d ppm", errPPM, cfg.sloErrPPM))
	}
	if maxSwitch > cfg.sloSwitch {
		failures = append(failures, fmt.Sprintf("switch %s > %s", maxSwitch, cfg.sloSwitch))
	}
	if p99 := hist.percentile(0.99); p99 > cfg.sloP99 {
		failures = append(failures, fmt.Sprintf("p99 %s > %s", p99, cfg.sloP99))
	}
	if len(rules) < 2 {
		failures = append(failures, "no policy switch was observed")
	}

	if len(failures) > 0 {
		return fmt.Errorf("%v", failures)
	}
	fmt.Println("RESULT              : ALL SLOs PASSED")
	return nil
}
