// Command sim verifies the batch output pipeline under a slow receiver and
// a paused low-tier receiver: zero duplicate writes, zero cross-receiver
// interleaving, 100% completeness, p99 <= 140ms on unaffected channels,
// and peak buffer memory <= 384MB.
package main

import (
	"crypto/rand"
	"flag"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"batchpipe/internal/pipe"
)

var memBudget = int64(384 << 20) // 384 MB

type simReceiver struct {
	delay time.Duration
	mu    sync.Mutex
	ids   []uint64
	seqs  []uint64
}

func (r *simReceiver) Write(res *pipe.Result) error {
	time.Sleep(r.delay)
	r.mu.Lock()
	r.ids = append(r.ids, res.ID)
	r.seqs = append(r.seqs, res.Seq)
	r.mu.Unlock()
	return nil
}

func (r *simReceiver) log() ([]uint64, []uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]uint64(nil), r.ids...), append([]uint64(nil), r.seqs...)
}

type producer struct {
	router   *pipe.Router
	receiver string
	rate     int
	payload  []byte
}

func (p *producer) run(stop <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	t := time.NewTicker(time.Second / time.Duration(p.rate))
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			if err := p.router.Emit(p.receiver, p.payload); err != nil {
				fmt.Fprintln(os.Stderr, "emit:", err)
			}
		}
	}
}

func main() {
	produceFor := flag.Duration("produce", 20*time.Second, "how long producers run")
	pauseAt := flag.Duration("pause-at", 8*time.Second, "when the low-tier receiver is paused")
	pauseFor := flag.Duration("pause-for", 45*time.Second, "low-tier pause duration")
	flag.Int64Var(&memBudget, "mem", memBudget, "buffer memory budget in bytes")
	flag.Parse()

	dir, err := os.MkdirTemp("", "batchpipe-sim")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(dir)

	rt := pipe.NewRouter(memBudget, dir)
	rt.StartRebalancer(250 * time.Millisecond)

	recvs := map[string]*simReceiver{
		"alpha": {delay: 1 * time.Millisecond},  // fast
		"bravo": {delay: 2 * time.Millisecond},  // fast
		"slow":  {delay: 15 * time.Millisecond}, // slow receiver
		"low":   {delay: 1 * time.Millisecond},  // low tier, pausable
	}
	rt.Register("alpha", pipe.TierHigh, recvs["alpha"])
	rt.Register("bravo", pipe.TierHigh, recvs["bravo"])
	rt.Register("slow", pipe.TierHigh, recvs["slow"])
	rt.Register("low", pipe.TierLow, recvs["low"])

	stop := make(chan struct{})
	var wg sync.WaitGroup
	rates := map[string]int{"alpha": 200, "bravo": 200, "slow": 120, "low": 100}
	for name, rate := range rates {
		payload := make([]byte, 4096)
		rand.Read(payload)
		p := &producer{router: rt, receiver: name, rate: rate, payload: payload}
		wg.Add(1)
		go p.run(stop, &wg)
	}

	// Pause the low-tier receiver mid-run for 45 seconds.
	go func() {
		time.Sleep(*pauseAt)
		rt.Sink("low").Pause()
		time.Sleep(*pauseFor)
		rt.Sink("low").Resume()
	}()

	time.Sleep(*produceFor)
	close(stop)
	wg.Wait()
	rt.Close()

	if !verify(rt, recvs) {
		os.Exit(1)
	}
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p * float64(len(sorted)))
	if i >= len(sorted) {
		i = len(sorted) - 1
	}
	return sorted[i]
}

func verify(rt *pipe.Router, recvs map[string]*simReceiver) bool {
	pass := true
	fmt.Println("==== verification report ====")
	for _, name := range []string{"alpha", "bravo", "slow", "low"} {
		rv := recvs[name]
		ids, seqs := rv.log()

		dups, orderViolations := 0, 0
		seen := map[uint64]bool{}
		for _, id := range ids {
			if seen[id] {
				dups++
			}
			seen[id] = true
		}
		for i, s := range seqs {
			if s != uint64(i+1) { // per-receiver seq must be 1..N contiguous, in order
				orderViolations++
			}
		}

		sink := rt.Sink(name)
		emitted := sink.Emitted()
		completeness := float64(0)
		if emitted > 0 {
			completeness = float64(len(ids)) / float64(emitted) * 100
		}

		lats := sink.Met.Snapshot()
		sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
		p99 := percentile(lats, 0.99)

		fmt.Printf("%-6s emitted=%6d written=%6d spilled=%6d dups=%d order-violations=%d completeness=%.2f%% p99=%v\n",
			name, emitted, len(ids), sink.Met.Spilled.Load(), dups, orderViolations, completeness, p99)
		if dups > 0 || orderViolations > 0 || int64(len(ids)) != emitted {
			pass = false
		}
		if (name == "alpha" || name == "bravo") && p99 > 140*time.Millisecond {
			fmt.Printf("  VIOLATION: %s p99 %v exceeds 140ms\n", name, p99)
			pass = false
		}
	}
	peak := rt.Budget().PeakBytes()
	fmt.Printf("peak buffer memory: %d MB (cap 384 MB)\n", peak>>20)
	if peak > memBudget {
		fmt.Println("  VIOLATION: memory cap exceeded")
		pass = false
	}
	if pass {
		fmt.Println("RESULT: PASS")
	} else {
		fmt.Println("RESULT: FAIL")
	}
	return pass
}
