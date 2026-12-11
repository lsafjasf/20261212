package harness

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"allocpools/internal/content"
	"allocpools/internal/pool"
)

const (
	DefaultJobs        = 100000
	DefaultHold        = 500 * time.Microsecond
	DefaultReconfigure = 500 * time.Microsecond
	P99Limit           = 160 * time.Millisecond
	RSSLimit           = int64(640 << 20)
)

type Options struct {
	Jobs             int
	Wait             time.Duration
	Hold             time.Duration
	ReconfigureEvery time.Duration
}

func DefaultOptions() Options {
	return Options{
		Jobs:             DefaultJobs,
		Wait:             pool.DefaultWait,
		Hold:             DefaultHold,
		ReconfigureEvery: DefaultReconfigure,
	}
}

type DeferResult struct {
	Succeeded bool    `json:"succeeded"`
	WaitedMS  float64 `json:"waited_ms"`
	Error     string  `json:"error,omitempty"`
}

type Result struct {
	Jobs              int             `json:"jobs"`
	ConcurrentTasks   int             `json:"concurrent_tasks"`
	Allocations       uint64          `json:"allocations"`
	Failures          int64           `json:"failures"`
	FailureRatePct    float64         `json:"failure_rate_pct"`
	P50MS             float64         `json:"p50_ms"`
	P99MS             float64         `json:"p99_ms"`
	P999MS            float64         `json:"p999_ms"`
	ContentMismatches int64           `json:"content_mismatches"`
	Reconfigurations  int64           `json:"reconfigurations"`
	GenerationCount   int             `json:"generation_count"`
	ElapsedMS         float64         `json:"elapsed_ms"`
	JobsPerSecond     float64         `json:"jobs_per_second"`
	RSSPeakBytes      int64           `json:"rss_peak_bytes"`
	MappedPeakBytes   int64           `json:"mapped_peak_bytes"`
	DeferredLarge     DeferResult     `json:"deferred_large"`
	Checks            map[string]bool `json:"checks"`
	Pass              bool            `json:"pass"`
}

// Run executes a 100k-goroutine allocation workload while continuously
// rotating small/large capacities. Every object is filled, checked after a
// reconfiguration window, and released.
func Run(opts Options) Result {
	if opts.Jobs <= 0 {
		opts.Jobs = DefaultJobs
	}
	if opts.Wait <= 0 {
		opts.Wait = pool.DefaultWait
	}
	if opts.ReconfigureEvery <= 0 {
		opts.ReconfigureEvery = DefaultReconfigure
	}
	cfg := pool.DefaultConfig()
	p, err := pool.New(cfg)
	if err != nil {
		result := Result{Jobs: opts.Jobs, Pass: false, Checks: map[string]bool{"pool_created": false}}
		result.DeferredLarge.Error = err.Error()
		return result
	}

	sampler := startRSSSampler()
	durations := make([]time.Duration, opts.Jobs)
	var failures atomic.Int64
	var mismatches atomic.Int64
	var reconfigs atomic.Int64
	var reconfigErr atomic.Value

	stopReconfigure := make(chan struct{})
	var reconfigWG sync.WaitGroup
	reconfigWG.Add(1)
	go func() {
		defer reconfigWG.Done()
		ticker := time.NewTicker(opts.ReconfigureEvery)
		defer ticker.Stop()
		toggle := false
		for {
			select {
			case <-ticker.C:
				toggle = !toggle
				next := cfg
				if toggle {
					next.SmallCapacity, next.LargeCapacity = 32<<20, 352<<20
				} else {
					next.SmallCapacity, next.LargeCapacity = 352<<20, 32<<20
				}
				if _, err := p.Reconfigure(next); err != nil {
					reconfigErr.Store(err.Error())
					return
				}
				reconfigs.Add(1)
			case <-stopReconfigure:
				return
			}
		}
	}()

	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(opts.Jobs)
	for job := 0; job < opts.Jobs; job++ {
		go func(job int) {
			defer wg.Done()
			size := sizeForJob(job, opts.Jobs)
			begin := time.Now()
			allocation, err := p.Allocate(size, opts.Wait)
			durations[job] = time.Since(begin)
			if err != nil {
				failures.Add(1)
				return
			}
			seed := uint64(job+1) * 0x9e3779b97f4a7c15
			content.Fill(allocation.Data, seed)
			if !content.Verify(allocation.Data, seed) {
				mismatches.Add(1)
			}
			if opts.Hold > 0 {
				time.Sleep(opts.Hold)
			}
			if !content.Verify(allocation.Data, seed) {
				mismatches.Add(1)
			}
			if err := allocation.Release(); err != nil {
				failures.Add(1)
			}
		}(job)
	}
	wg.Wait()
	elapsed := time.Since(start)
	close(stopReconfigure)
	reconfigWG.Wait()
	rssPeak := sampler.finish()
	stats := p.Stats()
	p.Close()

	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p50 := percentile(durations, 0.50)
	p99 := percentile(durations, 0.99)
	p999 := percentile(durations, 0.999)
	failed := failures.Load()
	failureRate := 100 * float64(failed) / float64(opts.Jobs)
	deferred := runDeferredLarge()

	result := Result{
		Jobs:              opts.Jobs,
		ConcurrentTasks:   opts.Jobs,
		Allocations:       stats.Allocations,
		Failures:          failed,
		FailureRatePct:    failureRate,
		P50MS:             durationMS(p50),
		P99MS:             durationMS(p99),
		P999MS:            durationMS(p999),
		ContentMismatches: mismatches.Load(),
		Reconfigurations:  reconfigs.Load(),
		GenerationCount:   stats.GenerationCount,
		ElapsedMS:         durationMS(elapsed),
		JobsPerSecond:     float64(opts.Jobs) / elapsed.Seconds(),
		RSSPeakBytes:      rssPeak,
		MappedPeakBytes:   stats.PeakMappedBytes,
		DeferredLarge:     deferred,
		Checks:            make(map[string]bool),
	}
	result.Checks["all_allocations_succeeded"] = failed == 0
	result.Checks["failure_rate_below_0_001_pct"] = failureRate < 0.001
	result.Checks["content_byte_exact"] = result.ContentMismatches == 0
	result.Checks["p99_at_most_160_ms"] = p99 <= P99Limit
	result.Checks["rss_at_most_640_mib"] = rssPeak > 0 && rssPeak <= RSSLimit
	result.Checks["reconfiguration_happened"] = result.Reconfigurations > 0
	result.Checks["large_deferred_within_8_s"] = deferred.Succeeded && deferred.WaitedMS <= 8000
	_, noReconfigError := reconfigErr.Load().(string)
	result.Checks["reconfiguration_had_no_error"] = !noReconfigError
	result.Pass = true
	for _, ok := range result.Checks {
		if !ok {
			result.Pass = false
		}
	}
	return result
}

func sizeForJob(job, jobs int) int {
	phaseSize := jobs / 10
	if phaseSize < 1 {
		phaseSize = 1
	}
	phase := (job / phaseSize) % 2
	large := false
	if phase == 0 {
		large = job%200 == 0
	} else {
		large = job%50 == 0
	}
	if large {
		switch job % 4 {
		case 0:
			return 65537
		case 1:
			return 81920
		case 2:
			return 98304
		default:
			return 114688
		}
	}
	small := [...]int{64, 96, 128, 192, 256, 512, 1024, 4096, 16384}
	value := (job*2654435761 + 17) & 0x7fffffff
	return small[value%len(small)]
}

func percentile(sorted []time.Duration, fraction float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(math.Ceil(fraction*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func durationMS(value time.Duration) float64 {
	return float64(value) / float64(time.Millisecond)
}

func (r Result) Summary() string {
	return fmt.Sprintf(
		"jobs=%d failures=%d p99=%.3fms rss=%.1fMiB mapped=%.1fMiB reconfigs=%d pass=%t",
		r.Jobs, r.Failures, r.P99MS,
		float64(r.RSSPeakBytes)/(1<<20), float64(r.MappedPeakBytes)/(1<<20),
		r.Reconfigurations, r.Pass,
	)
}
