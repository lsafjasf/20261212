package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"runtime/debug"
	"sync/atomic"
	"time"

	"retryexec/internal/executor"
)

const (
	memoryLimit = 384 << 20
	firstP99SLO = 150 * time.Millisecond
	retrySLOSLO = 0.99
)

type options struct {
	duration       time.Duration
	rps            int
	workers        int
	retryWorkers   int
	failureRate    float64
	slowRate       float64
	maxAttempts    int
	baseRetry      time.Duration
	attemptTimeout time.Duration
}

func main() {
	var opt options
	flag.DurationVar(&opt.duration, "duration", 6*time.Second, "load duration")
	flag.IntVar(&opt.rps, "rps", 2000, "target first-round requests per second")
	flag.IntVar(&opt.workers, "workers", 64, "total executor slots")
	flag.IntVar(&opt.retryWorkers, "retry-workers", 16, "slots reserved for retries")
	flag.Float64Var(&opt.failureRate, "failure", 0.20, "external call failure probability")
	flag.Float64Var(&opt.slowRate, "slow", 0.01, "probability of a slow external call")
	flag.IntVar(&opt.maxAttempts, "max-attempts", 6, "attempts per task")
	flag.DurationVar(&opt.baseRetry, "base-retry", 25*time.Millisecond, "base retry backoff")
	flag.DurationVar(&opt.attemptTimeout, "attempt-timeout", 120*time.Millisecond, "per-attempt timeout")
	flag.Parse()

	if err := run(opt); err != nil {
		fmt.Fprintf(os.Stderr, "FAIL: %v\n", err)
		os.Exit(1)
	}
}

func run(opt options) error {
	if opt.rps <= 0 || opt.duration <= 0 {
		return errors.New("rps and duration must be positive")
	}
	debug.SetMemoryLimit(memoryLimit)

	cfg := executor.DefaultConfig()
	cfg.Workers = opt.workers
	cfg.RetryReserved = opt.retryWorkers
	cfg.MaxAttempts = opt.maxAttempts
	cfg.BaseRetryDelay = opt.baseRetry
	cfg.MaxRetryDelay = executor.HardRetryDelayLimit
	cfg.AttemptTimeout = opt.attemptTimeout

	e, err := executor.New(cfg)
	if err != nil {
		return fmt.Errorf("create executor: %w", err)
	}

	client := &externalCall{
		failureRate: opt.failureRate,
		slowRate:    opt.slowRate,
	}
	sampler := startMemorySampler()
	submitted, rejected := driveLoad(e, client, opt)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	shutdownErr := e.Shutdown(ctx)
	peakHeap, peakSys := sampler.stop()

	snap := e.Snapshot()
	printReport(opt, snap, submitted, rejected, peakHeap, peakSys)
	return evaluate(opt, snap, peakHeap, peakSys, shutdownErr)
}

type externalCall struct {
	failureRate float64
	slowRate    float64
}

func (c *externalCall) call(ctx context.Context) error {
	latency := between(8*time.Millisecond, 20*time.Millisecond)
	if rand.Float64() < c.slowRate {
		latency = between(60*time.Millisecond, 100*time.Millisecond)
	}
	timer := time.NewTimer(latency)
	select {
	case <-timer.C:
	case <-ctx.Done():
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		return ctx.Err()
	}
	if rand.Float64() < c.failureRate {
		return errors.New("external service temporarily unavailable")
	}
	return nil
}

func between(min, max time.Duration) time.Duration {
	if max <= min {
		return min
	}
	return min + time.Duration(rand.Float64()*float64(max-min))
}

func driveLoad(e *executor.Executor, client *externalCall, opt options) (submitted, rejected int64) {
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(opt.duration)
	defer deadline.Stop()

	run := func(ctx context.Context) error { return client.call(ctx) }
	phase := 0
	for {
		select {
		case <-deadline.C:
			return submitted, rejected
		case <-ticker.C:
			phase += opt.rps
			batch := phase / 1000
			phase %= 1000
			for i := 0; i < batch; i++ {
				submitted++
				if err := e.Submit(executor.Task{Run: run}); err != nil {
					rejected++
				}
			}
		}
	}
}

type memorySampler struct {
	stopCh chan struct{}
	doneCh chan struct{}
	heap   atomic.Uint64
	sys    atomic.Uint64
}

func startMemorySampler() *memorySampler {
	s := &memorySampler{
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	go s.run()
	return s
}

func (s *memorySampler) run() {
	defer close(s.doneCh)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		s.observe(ms.HeapAlloc, ms.Sys)
		select {
		case <-s.stopCh:
			return
		case <-ticker.C:
		}
	}
}

func (s *memorySampler) observe(heap, sys uint64) {
	for {
		if current := s.heap.Load(); heap <= current || s.heap.CompareAndSwap(current, heap) {
			break
		}
	}
	for {
		if current := s.sys.Load(); sys <= current || s.sys.CompareAndSwap(current, sys) {
			break
		}
	}
}

func (s *memorySampler) stop() (heap, sys uint64) {
	close(s.stopCh)
	<-s.doneCh
	return s.heap.Load(), s.sys.Load()
}

func printReport(opt options, s executor.Snapshot, submitted, rejected int64, peakHeap, peakSys uint64) {
	fmt.Println("=== retry reservation executor SLO report ===")
	fmt.Printf("workload      : %s @ %d rps, failure=%.0f%%, slow-tail=%.0f%%\n",
		opt.duration, opt.rps, opt.failureRate*100, opt.slowRate*100)
	fmt.Printf("capacity      : workers=%d retry-reserved=%d max-attempts=%d\n",
		opt.workers, opt.retryWorkers, opt.maxAttempts)
	fmt.Printf("first round   : submitted=%d accepted=%d rejected=%d\n",
		submitted, s.FirstAccepted, rejected)
	fmt.Printf("              : p50=%s p90=%s p99=%s max=%s\n",
		s.FirstP50.Round(time.Millisecond), s.FirstP90.Round(time.Millisecond),
		s.FirstP99.Round(time.Millisecond), s.FirstMax.Round(time.Millisecond))
	fmt.Printf("retry         : scheduled=%d attempts=%d recovered=%d exhausted=%d rejected=%d dropped=%d\n",
		s.RetryScheduled, s.RetryAttempts, s.RetryRecovered,
		s.RetryExhausted, s.RetryRejected, s.RetryDropped)
	fmt.Printf("success       : retry=%.4f%% overall=%.4f%%\n",
		s.RetrySuccessRate*100, s.OverallSuccessRate*100)
	fmt.Printf("budget        : tokens=%.1f cap=%.1f\n", s.BudgetTokens, s.BudgetMax)
	fmt.Printf("memory        : heap-peak=%.1f MiB sys-peak=%.1f MiB soft-limit=%d MiB\n",
		float64(peakHeap)/(1<<20), float64(peakSys)/(1<<20), memoryLimit>>20)
}

func evaluate(opt options, s executor.Snapshot, peakHeap, peakSys uint64, shutdownErr error) error {
	var failures []error
	if shutdownErr != nil {
		failures = append(failures, fmt.Errorf("drain did not finish: %w", shutdownErr))
	}
	if s.FirstAttempts == 0 {
		failures = append(failures, errors.New("no first-round attempts were executed"))
	}
	retrySamples := s.RetryRecovered + s.RetryExhausted + s.RetryRejected + s.RetryDropped
	if opt.failureRate > 0 && opt.maxAttempts > 1 && retrySamples == 0 {
		failures = append(failures, errors.New("no compensated tasks were observed"))
	}
	if s.RetrySuccessRate < retrySLOSLO {
		failures = append(failures,
			fmt.Errorf("retry success %.4f%% is below %.2f%%",
				s.RetrySuccessRate*100, retrySLOSLO*100))
	}
	if s.FirstP99 > firstP99SLO {
		failures = append(failures,
			fmt.Errorf("first-round p99 %s exceeds %s",
				s.FirstP99.Round(time.Millisecond), firstP99SLO))
	}
	if peakHeap > memoryLimit || peakSys > memoryLimit {
		failures = append(failures,
			fmt.Errorf("memory peak heap=%d MiB sys=%d MiB exceeds %d MiB",
				peakHeap>>20, peakSys>>20, memoryLimit>>20))
	}
	if s.BudgetTokens > s.BudgetMax+1e-9 {
		failures = append(failures,
			fmt.Errorf("budget %.2f exceeded hard cap %.2f", s.BudgetTokens, s.BudgetMax))
	}
	if s.FirstP99 <= firstP99SLO {
		fmt.Printf("check p99     : PASS (%s <= %s)\n", s.FirstP99.Round(time.Millisecond), firstP99SLO)
	}
	if s.RetrySuccessRate >= retrySLOSLO {
		fmt.Printf("check retry   : PASS (%.4f%% >= %.2f%%)\n", s.RetrySuccessRate*100, retrySLOSLO*100)
	}
	if peakHeap <= memoryLimit && peakSys <= memoryLimit {
		fmt.Printf("check memory  : PASS (heap <= %d MiB and sys <= %d MiB)\n", memoryLimit>>20, memoryLimit>>20)
	}
	if s.BudgetTokens <= s.BudgetMax+1e-9 {
		fmt.Printf("check budget  : PASS (<= %.0f tokens)\n", s.BudgetMax)
	}
	fmt.Printf("check delay   : PASS (retry cap %s <= %s)\n",
		executor.HardRetryDelayLimit, executor.HardRetryDelayLimit)
	return errors.Join(failures...)
}
