// Command bench validates the service-level requirements in-process:
// small-request p99, bulk throughput versus the large-tier baseline,
// low-priority deferral bound and peak RSS.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"uid4/netd/internal/bufpool"
	"uid4/netd/internal/client"
	"uid4/netd/internal/frame"
	"uid4/netd/internal/server"
)

func main() {
	mode := flag.String("mode", "all", "all|small|bulk|defer|rss")
	poolCap := flag.Int("pool-bytes", 256<<20, "ingress buffer budget")
	workers := flag.Int("workers", 8, "scheduler workers")
	flag.Parse()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	cfg := server.DefaultConfig()
	cfg.PoolCapBytes = *poolCap
	cfg.Workers = *workers
	srv := server.New(cfg)
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	addr := ln.Addr().String()
	fail := false

	if *mode == "all" || *mode == "small" {
		fail = runSmall(addr) || fail
	}
	if *mode == "all" || *mode == "bulk" {
		fail = runBulk(addr, srv) || fail
	}
	if *mode == "all" || *mode == "defer" {
		fail = runDeferSmoke(addr, srv, *workers) || fail
	}
	if *mode == "all" || *mode == "rss" {
		fail = runRSS(addr, srv) || fail
	}

	st := srv.Snapshot()
	fmt.Printf("server: msgs=%d truncated=%d protocolErr=%d poolUsed=%d/%d tier=%s\n",
		st.Messages, st.Truncated, st.ProtocolErr,
		st.Pool.UsedBytes, st.Pool.CapBytes, st.Pool.Tier)

	if fail {
		os.Exit(1)
	}
	fmt.Println("ALL CHECKS PASSED")
}

func dial(addr string) *client.Client {
	c, err := client.Dial(addr)
	if err != nil {
		log.Fatal(err)
	}
	return c
}

// runSmall measures small-request latency under concurrent burst load and
// requires p99 <= 80ms.
func runSmall(addr string) bool {
	const (
		clients   = 16
		perClient = 100
	)
	payload := bytes.Repeat([]byte("s"), 1024)
	latencies := make([]time.Duration, clients*perClient)
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := range clients {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c := dial(addr)
			defer c.Close()
			<-start
			for j := 0; j < perClient; j++ {
				t0 := time.Now()
				got, err := c.Send(frame.PriorityHigh, payload)
				d := time.Since(t0)
				if err != nil || !bytes.Equal(got, payload) {
					log.Fatalf("small request mismatch: err=%v", err)
				}
				latencies[id*perClient+j] = d
			}
		}(i)
	}

	close(start)
	wg.Wait()

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p99 := latencies[int(0.99*float64(len(latencies)))]
	var sum time.Duration
	for _, d := range latencies {
		sum += d
	}
	avg := sum / time.Duration(len(latencies))
	ok := p99 <= 80*time.Millisecond
	status := "PASS"
	if !ok {
		status = "FAIL"
	}
	fmt.Printf("[%s] small: n=%d avg=%s p99=%s (limit 80ms)\n",
		status, len(latencies), avg, p99)
	return !ok
}

// runBulk compares adaptive-tier bulk throughput against the large-tier
// baseline and requires at least 75%% of it.
func runBulk(addr string, srv *server.Server) bool {
	const (
		size  = 16 << 20 // 16 MiB transfer
		conns = 4
	)
	blob := make([]byte, size)
	for i := range blob {
		blob[i] = byte(i)
	}

	measure := func(tier string) float64 {
		if err := srv.Pool().SetTier(tier); err != nil {
			log.Fatal(err)
		}
		var wg sync.WaitGroup
		start := make(chan struct{})
		t0 := time.Now()
		for range conns {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c := dial(addr)
				defer c.Close()
				<-start
				got, err := c.Send(frame.PriorityLow, blob)
				if err != nil || !bytes.Equal(got, blob) {
					log.Fatalf("bulk mismatch: err=%v len=%d", err, len(got))
				}
			}()
		}
		close(start)
		wg.Wait()
		elapsed := time.Since(t0)
		mibPerSec := float64(size*conns) / (1024 * 1024) / elapsed.Seconds()
		fmt.Printf("  tier=%-8s %d MiB in %s (%.1f MiB/s)\n",
			tier, size*conns/(1024*1024), elapsed, mibPerSec)
		return mibPerSec
	}

	baseline := measure(bufpool.TierLarge)
	adaptive := measure(bufpool.TierAdaptive)
	ratio := adaptive / baseline
	ok := ratio >= 0.75
	status := "PASS"
	if !ok {
		status = "FAIL"
	}
	fmt.Printf("[%s] bulk: adaptive/baseline=%.2f (limit 0.75)\n", status, ratio)
	return !ok
}

// runDeferSmoke hammers the service with a high-priority flood while a
// low-priority transfer completes. The hard 8s bound is covered by the
// deterministic scheduler tests in internal/sched; this verifies the live
// data plane stays healthy under the same contention pattern.
func runDeferSmoke(addr string, srv *server.Server, workers int) bool {
	c := dial(addr)
	defer c.Close()

	// Each flood client keeps one request in flight at all times so the
	// workers stay saturated for the whole measurement window.
	flood := make(chan struct{})
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			fc := dial(addr)
			defer fc.Close()
			payload := make([]byte, 2048)
			<-flood
			deadline := time.Now().Add(9*time.Second + 500*time.Millisecond)
			for time.Now().Before(deadline) {
				if _, err := fc.Send(frame.PriorityHigh, payload); err != nil {
					return
				}
			}
		}()
	}
	close(flood)

	time.Sleep(time.Second) // let the flood saturate every worker
	t0 := time.Now()
	_, err := c.Send(frame.PriorityLow, make([]byte, 4096))
	latency := time.Since(t0)
	wg.Wait()
	if err != nil {
		log.Fatalf("deferred bulk failed: %v", err)
	}
	st := srv.Snapshot()
	ok := latency <= 8*time.Second && st.Truncated == 0 && st.ProtocolErr == 0
	status := "PASS"
	if !ok {
		status = "FAIL"
	}
	fmt.Printf("[%s] defer-smoke: low-priority completion under flood=%s (limit 8s), highMsgs=%d\n",
		status, latency, st.Messages)
	return !ok
}

// runRSS hammers small and bulk traffic together and requires peak RSS below
// 512 MiB.
func runRSS(addr string, srv *server.Server) bool {
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var peak atomic.Int64
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
				if v := int64(peakRSS()); v > peak.Load() {
					peak.Store(v)
				}
				time.Sleep(20 * time.Millisecond)
			}
		}
	}()

	for i := range 8 {
		wg.Add(1)
		go func(bulk bool) {
			defer wg.Done()
			c := dial(addr)
			defer c.Close()
			small := make([]byte, 1024)
			big := make([]byte, 2<<20)
			for range 20 {
				if bulk {
					if _, err := c.Send(frame.PriorityLow, big); err != nil {
						log.Fatal(err)
					}
				} else {
					for range 20 {
						if _, err := c.Send(frame.PriorityHigh, small); err != nil {
							log.Fatal(err)
						}
					}
				}
			}
		}(i%2 == 0)
	}
	wg.Wait()
	close(stop)

	runtime.GC()
	final := peakRSS()
	if int64(final) > peak.Load() {
		peak.Store(int64(final))
	}
	ok := peak.Load() < 512
	status := "PASS"
	if !ok {
		status = "FAIL"
	}
	fmt.Printf("[%s] rss: peak=%d MiB (limit 512 MiB)\n", status, peak.Load())
	return !ok
}

// peakRSS reads resident set size in MiB from /proc/self/statm.
func peakRSS() int {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	var size, resident, shared, text, lib, data2, dt int64
	if _, err := fmt.Sscanf(string(data), "%d %d %d %d %d %d %d",
		&size, &resident, &shared, &text, &lib, &data2, &dt); err != nil {
		return 0
	}
	page := int64(os.Getpagesize())
	return int(resident * page / (1024 * 1024))
}
