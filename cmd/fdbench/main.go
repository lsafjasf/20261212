package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

type config struct {
	baseURL      string
	filePath     string
	requests     int
	concurrency  int
	lowPercent   int
	lowHoldMS    int
	requestDelay time.Duration
}

type serverStats struct {
	Healthy struct {
		Attempts         uint64  `json:"attempts"`
		OpenFailures     uint64  `json:"open_failures"`
		OpenFailureRatio float64 `json:"open_failure_ratio"`
		P99Millis        float64 `json:"p99_ms"`
	} `json:"healthy"`
	FDs struct {
		Baseline  int     `json:"baseline"`
		Cap       int     `json:"cap"`
		Peak      int     `json:"peak"`
		PeakRatio float64 `json:"peak_ratio"`
	} `json:"fds"`
}

func main() {
	cfg := parseFlags()
	if err := run(cfg); err != nil {
		fmt.Fprintln(os.Stderr, "fdbench:", err)
		os.Exit(1)
	}
}

func parseFlags() config {
	var cfg config
	flag.StringVar(&cfg.baseURL, "url", "http://127.0.0.1:8080", "fdguard base URL")
	flag.StringVar(&cfg.filePath, "path", "payload.txt", "file path under the server file root")
	flag.IntVar(&cfg.requests, "requests", 2000, "total requests to issue")
	flag.IntVar(&cfg.concurrency, "concurrency", 64, "total request workers")
	flag.IntVar(&cfg.lowPercent, "low-percent", 80, "percentage of low-priority requests")
	flag.IntVar(&cfg.lowHoldMS, "low-hold-ms", 5, "milliseconds a low-priority request holds its lease")
	flag.DurationVar(&cfg.requestDelay, "request-delay", 0, "optional delay between requests per worker")
	flag.Parse()
	return cfg
}

func run(cfg config) error {
	if cfg.requests <= 0 || cfg.concurrency <= 0 || cfg.concurrency > cfg.requests {
		return fmt.Errorf("invalid request/concurrency values")
	}
	if cfg.lowPercent < 0 {
		cfg.lowPercent = 0
	}
	if cfg.lowPercent > 100 {
		cfg.lowPercent = 100
	}
	base, err := url.Parse(cfg.baseURL)
	if err != nil {
		return err
	}
	highURL := requestURL(base, cfg.filePath, "high", 0)
	lowURL := requestURL(base, cfg.filePath, "low", cfg.lowHoldMS)
	highCount := cfg.requests * (100 - cfg.lowPercent) / 100
	if highCount == 0 && cfg.lowPercent < 100 {
		highCount = 1
	}
	lowCount := cfg.requests - highCount
	highWorkers := minInt(cfg.concurrency, highCount)
	lowWorkers := minInt(cfg.concurrency, lowCount)

	highClient := newClient(maxInt(1, highWorkers))
	lowClient := newClient(maxInt(1, lowWorkers))
	defer highClient.CloseIdleConnections()
	defer lowClient.CloseIdleConnections()
	highJobs := make(chan struct{}, highCount)
	lowJobs := make(chan struct{}, lowCount)
	var highFailures atomic.Uint64
	var lowDeferred atomic.Uint64
	var lowFailures atomic.Uint64
	var lowFailureSample atomic.Pointer[string]

	var workers sync.WaitGroup
	startWorker := func(client *http.Client, target string, healthy bool, jobs <-chan struct{}) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for range jobs {
				status, requestErr := issue(client, target)
				switch {
				case healthy && (requestErr != nil || status != http.StatusOK):
					highFailures.Add(1)
				case !healthy && status == http.StatusTooManyRequests:
					lowDeferred.Add(1)
				case !healthy && (requestErr != nil || status != http.StatusOK):
					lowFailures.Add(1)
					sample := fmt.Sprintf("status=%d err=%v", status, requestErr)
					lowFailureSample.CompareAndSwap(nil, &sample)
				}
				if cfg.requestDelay > 0 {
					time.Sleep(cfg.requestDelay)
				}
			}
		}()
	}
	for i := 0; i < highWorkers; i++ {
		startWorker(highClient, highURL, true, highJobs)
	}
	for i := 0; i < lowWorkers; i++ {
		startWorker(lowClient, lowURL, false, lowJobs)
	}

	started := time.Now()
	for i := 0; i < highCount; i++ {
		highJobs <- struct{}{}
	}
	close(highJobs)
	for i := 0; i < lowCount; i++ {
		lowJobs <- struct{}{}
	}
	close(lowJobs)
	workers.Wait()
	elapsed := time.Since(started)

	stats, err := fetchStats(highClient, base)
	if err != nil {
		return err
	}
	fmt.Printf("client requests=%d high_failures=%d low_deferred=%d low_failures=%d wall=%s\n",
		cfg.requests, highFailures.Load(), lowDeferred.Load(), lowFailures.Load(), elapsed.Round(time.Millisecond))
	fmt.Printf("server healthy_attempts=%d open_failures=%d failure_ratio=%.8f p99=%.2fms fd_peak=%d/%d ratio=%.4f\n",
		stats.Healthy.Attempts, stats.Healthy.OpenFailures, stats.Healthy.OpenFailureRatio,
		stats.Healthy.P99Millis, stats.FDs.Peak, stats.FDs.Cap, stats.FDs.PeakRatio)
	if sample := lowFailureSample.Load(); sample != nil {
		fmt.Printf("first low-priority failure: %s\n", *sample)
	}

	attempts := stats.Healthy.Attempts
	if attempts == 0 {
		return fmt.Errorf("server recorded no healthy requests")
	}
	if stats.Healthy.OpenFailureRatio >= 0.0001 {
		return fmt.Errorf("healthy open failure ratio %.8f exceeds 0.0001", stats.Healthy.OpenFailureRatio)
	}
	clientFailureBudget := uint64(float64(attempts) * 0.0001)
	if highFailures.Load() > clientFailureBudget {
		return fmt.Errorf("client observed %d healthy failures, budget %d", highFailures.Load(), clientFailureBudget)
	}
	if stats.Healthy.P99Millis > 120 {
		return fmt.Errorf("healthy p99 %.2fms exceeds 120ms", stats.Healthy.P99Millis)
	}
	if stats.FDs.PeakRatio > 1.2 {
		return fmt.Errorf("fd peak ratio %.4f exceeds 1.2", stats.FDs.PeakRatio)
	}
	fmt.Println("SLO PASS")
	return nil
}

func newClient(limit int) *http.Client {
	if limit < 1 {
		limit = 1
	}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:          limit,
		MaxIdleConnsPerHost:   limit,
		MaxConnsPerHost:       limit,
		IdleConnTimeout:       30 * time.Second,
		ResponseHeaderTimeout: 5 * time.Second,
	}
	return &http.Client{Transport: transport, Timeout: 10 * time.Second}
}

func requestURL(base *url.URL, path, priority string, holdMS int) string {
	target := *base
	target.Path = "/files"
	query := target.Query()
	query.Set("path", path)
	query.Set("priority", priority)
	if holdMS > 0 {
		query.Set("hold_ms", strconv.Itoa(holdMS))
	}
	target.RawQuery = query.Encode()
	return target.String()
}

func issue(client *http.Client, target string) (int, error) {
	response, err := client.Get(target)
	if err != nil {
		return 0, err
	}
	_, copyErr := io.Copy(io.Discard, response.Body)
	closeErr := response.Body.Close()
	if copyErr != nil {
		return response.StatusCode, copyErr
	}
	return response.StatusCode, closeErr
}

func fetchStats(client *http.Client, base *url.URL) (serverStats, error) {
	target := *base
	target.Path = "/stats"
	target.RawQuery = ""
	response, err := client.Get(target.String())
	if err != nil {
		return serverStats{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return serverStats{}, fmt.Errorf("stats status %d", response.StatusCode)
	}
	var stats serverStats
	err = json.NewDecoder(response.Body).Decode(&stats)
	return stats, err
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
