package main

import (
	"bytes"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type result struct {
	status  int
	latency time.Duration
	version string
}

func main() {
	url := flag.String("url", "http://127.0.0.1:8080/v1/pricing", "target URL")
	duration := flag.Duration("duration", 10*time.Second, "load duration")
	concurrency := flag.Int("concurrency", 32, "parallel workers")
	body := flag.String("body", `{"sku":"basic","quantity":2,"coupon":"SAVE10"}`, "request body")
	flag.Parse()

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        *concurrency * 2,
			MaxIdleConnsPerHost: *concurrency * 2,
		},
	}
	payload := []byte(*body)
	deadline := time.Now().Add(*duration)
	results := make(chan result, *concurrency*4)
	var workers sync.WaitGroup
	var failures atomic.Uint64

	for i := 0; i < *concurrency; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for time.Now().Before(deadline) {
				start := time.Now()
				req, err := http.NewRequest(http.MethodPost, *url, bytes.NewReader(payload))
				if err != nil {
					failures.Add(1)
					continue
				}
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				if err != nil {
					failures.Add(1)
					continue
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
				results <- result{
					status:  resp.StatusCode,
					latency: time.Since(start),
					version: resp.Header.Get("X-App-Version"),
				}
			}
		}()
	}
	go func() {
		workers.Wait()
		close(results)
	}()

	var latencies []time.Duration
	statuses := map[int]int{}
	versions := map[string]int{}
	for r := range results {
		latencies = append(latencies, r.latency)
		statuses[r.status]++
		versions[r.version]++
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	if len(latencies) == 0 {
		fmt.Fprintf(os.Stderr, "no successful HTTP exchanges; transport failures=%d\n", failures.Load())
		os.Exit(1)
	}

	fmt.Printf("requests=%d transport_failures=%d statuses=%v versions=%v\n",
		len(latencies), failures.Load(), statuses, versions)
	fmt.Printf("p50=%s p95=%s p99=%s max=%s\n",
		percentile(latencies, 0.50), percentile(latencies, 0.95),
		percentile(latencies, 0.99), latencies[len(latencies)-1])
}

func percentile(values []time.Duration, p float64) time.Duration {
	idx := int(float64(len(values)-1) * p)
	return values[idx]
}
