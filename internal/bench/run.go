package bench

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"sync/atomic"
	"time"

	"tierguard/internal/guard"
)

const mib = int64(1 << 20)

type Options struct {
	WorkDir     string
	HotFiles    int
	HotMiB      int64
	ColdFiles   int
	ColdMiB     int64
	BlockSize   int
	MemoryMiB   int64
	CacheMiB    int64
	BudgetMiB   int64
	BurstMiB    int64
	Workers     int
	Coverage    float64
	ReadSamples int
}

func DefaultOptions() Options {
	return Options{
		HotFiles:    48,
		HotMiB:      8,
		ColdFiles:   24,
		ColdMiB:     16,
		BlockSize:   128 << 10,
		MemoryMiB:   160,
		CacheMiB:    48,
		BudgetMiB:   32768,
		BurstMiB:    256,
		Workers:     8,
		Coverage:    0.65,
		ReadSamples: 4096,
	}
}

type DatasetStats struct {
	HotFiles  int   `json:"hot_files"`
	HotBytes  int64 `json:"hot_bytes"`
	ColdFiles int   `json:"cold_files"`
	ColdBytes int64 `json:"cold_bytes"`
}

type CorruptionStats struct {
	Probes   int `json:"probes"`
	Detected int `json:"detected"`
	Missed   int `json:"missed"`
	Leaked   int `json:"leaked"`
}

type LatencyStats struct {
	Samples int     `json:"samples"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	P99MS   float64 `json:"p99_ms"`
}

type ThroughputStats struct {
	BaselineBytesPerSecond int64   `json:"baseline_bytes_per_second"`
	BudgetedBytesPerSecond int64   `json:"budgeted_bytes_per_second"`
	Ratio                  float64 `json:"ratio"`
}

type CoverageStats struct {
	BaselineBytes    int64   `json:"baseline_bytes"`
	SampledBytes     int64   `json:"sampled_bytes"`
	TrafficReduction float64 `json:"traffic_reduction"`
}

type MemoryStats struct {
	BaselineHeapBytes int64 `json:"baseline_heap_bytes"`
	PeakHeapBytes     int64 `json:"peak_heap_bytes"`
	ExtraHeapBytes    int64 `json:"extra_heap_bytes"`
	CacheResident     int64 `json:"cache_resident_bytes"`
	MetadataBytes     int64 `json:"metadata_bytes"`
	MemoryLimit       int64 `json:"memory_limit_bytes"`
}

type Check struct {
	Name   string `json:"name"`
	Passed bool   `json:"passed"`
	Detail string `json:"detail"`
}

type Report struct {
	StartedAt  time.Time       `json:"started_at"`
	DurationMS float64         `json:"duration_ms"`
	Config     Options         `json:"config"`
	Dataset    DatasetStats    `json:"dataset"`
	Corruption CorruptionStats `json:"corruption"`
	HotRead    LatencyStats    `json:"hot_read"`
	HotVerify  LatencyStats    `json:"hot_verify"`
	Cold       ThroughputStats `json:"cold_throughput"`
	Coverage   CoverageStats   `json:"coverage"`
	Memory     MemoryStats     `json:"memory"`
	FinalStats guard.Stats     `json:"final_stats"`
	Checks     []Check         `json:"checks"`
	Passed     bool            `json:"passed"`
}

func Run(ctx context.Context, opts Options) (Report, error) {
	started := time.Now()
	report := Report{StartedAt: started, Config: opts}
	if err := normalizeOptions(&opts); err != nil {
		return report, err
	}
	report.Config = opts
	if opts.WorkDir == "" {
		dir, err := os.MkdirTemp("", "tierguard-bench-*")
		if err != nil {
			return report, err
		}
		opts.WorkDir = dir
		defer os.RemoveAll(dir)
	}
	if err := os.MkdirAll(opts.WorkDir, 0o755); err != nil {
		return report, err
	}

	dataset, err := GenerateDataset(opts.WorkDir,
		opts.HotFiles, opts.HotMiB*mib,
		opts.ColdFiles, opts.ColdMiB*mib,
		opts.BlockSize)
	if err != nil {
		return report, err
	}
	report.Dataset = DatasetStats{
		HotFiles:  len(dataset.Hot),
		HotBytes:  int64(opts.HotFiles) * opts.HotMiB * mib,
		ColdFiles: len(dataset.Cold),
		ColdBytes: int64(opts.ColdFiles) * opts.ColdMiB * mib,
	}

	runtime.GC()
	debug.FreeOSMemory()
	memory := startMemorySampler()
	defer memory.stopSampler()
	cfg := guard.DefaultConfig()
	cfg.BlockSize = opts.BlockSize
	cfg.MemoryLimit = opts.MemoryMiB * mib
	cfg.CacheBytes = opts.CacheMiB * mib
	cfg.IOBudgetBytesPerSecond = opts.BudgetMiB * mib
	cfg.IOBurstBytes = opts.BurstMiB * mib
	cfg.ScrubWorkers = opts.Workers
	cfg.ColdCoverage = opts.Coverage
	store, err := guard.New(cfg)
	if err != nil {
		return report, err
	}
	defer store.Close()

	hot, cold, err := registerDataset(store, dataset)
	if err != nil {
		return report, err
	}
	report.Corruption, err = probeCorruption(ctx, store, opts.WorkDir, opts.BlockSize)
	if err != nil {
		return report, err
	}
	report.HotRead, err = measureHotReads(ctx, store, hot, opts.ReadSamples)
	if err != nil {
		return report, err
	}
	report.HotVerify, err = measureHotVerification(ctx, store, hot)
	if err != nil {
		return report, err
	}

	if err := store.SetCoverage(guard.Cold, 1); err != nil {
		return report, err
	}
	baseline, err := store.BaselineScan(ctx, cold, opts.Workers)
	if err != nil {
		return report, err
	}
	budgeted, err := store.Scrub(ctx, cold, guard.Cold, 0x51ed)
	if err != nil {
		return report, err
	}
	report.Cold = ThroughputStats{
		BaselineBytesPerSecond: rate(baseline.VerifiedBytes, baseline.DurationNanos),
		BudgetedBytesPerSecond: rate(budgeted.VerifiedBytes, budgeted.DurationNanos),
	}
	report.Cold.Ratio = ratio(report.Cold.BudgetedBytesPerSecond, report.Cold.BaselineBytesPerSecond)

	if err := store.SetCoverage(guard.Cold, opts.Coverage); err != nil {
		return report, err
	}
	sampled, err := store.Scrub(ctx, cold, guard.Cold, 0xc0ffee)
	if err != nil {
		return report, err
	}
	report.Coverage = CoverageStats{
		BaselineBytes: baseline.VerifiedBytes,
		SampledBytes:  sampled.VerifiedBytes,
	}
	report.Coverage.TrafficReduction = 1 - ratio(report.Coverage.SampledBytes, report.Coverage.BaselineBytes)

	report.FinalStats = store.Stats()
	report.Memory = memory.snapshot(store)
	report.Checks = evaluate(report)
	report.Passed = allPassed(report.Checks)
	report.DurationMS = time.Since(started).Seconds() * 1000
	return report, nil
}

func normalizeOptions(opts *Options) error {
	if opts.HotFiles < 1 || opts.ColdFiles < 1 {
		return fmt.Errorf("hot and cold file counts must be positive")
	}
	if opts.HotMiB < 1 || opts.ColdMiB < 1 {
		return fmt.Errorf("hot and cold file sizes must be positive")
	}
	if opts.BlockSize < 4096 {
		return fmt.Errorf("block size must be at least 4096")
	}
	if opts.MemoryMiB < 16 || opts.CacheMiB < 0 || opts.CacheMiB >= opts.MemoryMiB {
		return fmt.Errorf("invalid memory or cache budget")
	}
	if opts.BudgetMiB < 1 || opts.BurstMiB < 1 {
		return fmt.Errorf("invalid I/O budget")
	}
	if opts.Workers < 1 {
		return fmt.Errorf("workers must be positive")
	}
	if opts.Coverage < 0 || opts.Coverage > 1 {
		return fmt.Errorf("coverage must be within [0, 1]")
	}
	if opts.ReadSamples < 100 {
		return fmt.Errorf("read samples must be at least 100")
	}
	return nil
}

func registerDataset(store *guard.Guard, dataset Dataset) ([]*guard.File, []*guard.File, error) {
	hot := make([]*guard.File, 0, len(dataset.Hot))
	for _, path := range dataset.Hot {
		file, err := store.Register(path, guard.Hot)
		if err != nil {
			return nil, nil, err
		}
		hot = append(hot, file)
	}
	cold := make([]*guard.File, 0, len(dataset.Cold))
	for _, path := range dataset.Cold {
		file, err := store.Register(path, guard.Cold)
		if err != nil {
			return nil, nil, err
		}
		cold = append(cold, file)
	}
	return hot, cold, nil
}

func probeCorruption(ctx context.Context, store *guard.Guard, dir string, blockSize int) (CorruptionStats, error) {
	stats := CorruptionStats{Probes: 2}
	for index, tier := range []guard.Tier{guard.Hot, guard.Cold} {
		path := filepath.Join(dir, fmt.Sprintf("probe-%d.dat", index))
		if err := createFile(path, int64(blockSize*4), uint64(index)+7, blockSize); err != nil {
			return stats, err
		}
		file, err := store.Register(path, tier)
		if err != nil {
			return stats, err
		}
		if tier == guard.Cold {
			if err := store.SetCoverage(guard.Cold, 0); err != nil {
				return stats, err
			}
		}
		if err := corruptByte(path, int64(blockSize)+19); err != nil {
			return stats, err
		}
		dst := make([]byte, blockSize)
		count, err := store.ReadAt(ctx, file, dst, int64(blockSize))
		if !errors.Is(err, guard.ErrCorruptBlock) {
			stats.Missed++
			continue
		}
		stats.Detected++
		if count != 0 {
			stats.Leaked++
		}
	}
	return stats, nil
}

func measureHotReads(ctx context.Context, store *guard.Guard, files []*guard.File, samples int) (LatencyStats, error) {
	if len(files) == 0 {
		return LatencyStats{}, fmt.Errorf("no hot files")
	}
	durations := make([]time.Duration, samples)
	dst := make([]byte, 4096)
	state := uint64(0x123456789abcdef)
	for sample := 0; sample < samples; sample++ {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		file := files[int(state%uint64(len(files)))]
		offset := int64(state % uint64(file.Size()-int64(len(dst))))
		started := time.Now()
		count, err := store.ReadAt(ctx, file, dst, offset)
		durations[sample] = time.Since(started)
		if err != nil {
			return LatencyStats{}, fmt.Errorf("hot read sample: %w", err)
		}
		if count != len(dst) {
			return LatencyStats{}, fmt.Errorf("hot read returned %d bytes", count)
		}
	}
	sort.Slice(durations, func(left, right int) bool {
		return durations[left] < durations[right]
	})
	return LatencyStats{
		Samples: samples,
		P50MS:   durationMS(durations[samples/2]),
		P95MS:   durationMS(durations[samples*95/100]),
		P99MS:   durationMS(durations[samples*99/100]),
	}, nil
}

func measureHotVerification(ctx context.Context, store *guard.Guard, files []*guard.File) (LatencyStats, error) {
	if len(files) == 0 {
		return LatencyStats{}, fmt.Errorf("no hot files")
	}
	durations := make([]time.Duration, len(files))
	for index, file := range files {
		started := time.Now()
		result, err := store.BaselineScan(ctx, []*guard.File{file}, 1)
		durations[index] = time.Since(started)
		if err != nil {
			return LatencyStats{}, err
		}
		if result.VerifiedBytes != file.Size() {
			return LatencyStats{}, fmt.Errorf("hot verify covered %d of %d bytes",
				result.VerifiedBytes, file.Size())
		}
	}
	sort.Slice(durations, func(left, right int) bool {
		return durations[left] < durations[right]
	})
	count := len(durations)
	return LatencyStats{
		Samples: count,
		P50MS:   durationMS(durations[count/2]),
		P95MS:   durationMS(durations[count*95/100]),
		P99MS:   durationMS(durations[count*99/100]),
	}, nil
}

func corruptByte(path string, offset int64) error {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer file.Close()
	one := []byte{0}
	if _, err := file.ReadAt(one, offset); err != nil {
		return err
	}
	one[0] ^= 0xff
	_, err = file.WriteAt(one, offset)
	return err
}

type memorySampler struct {
	stop     chan struct{}
	done     chan struct{}
	baseline atomic.Uint64
	peak     atomic.Uint64
}

func startMemorySampler() *memorySampler {
	sampler := &memorySampler{stop: make(chan struct{}), done: make(chan struct{})}
	var baseline runtime.MemStats
	runtime.ReadMemStats(&baseline)
	sampler.baseline.Store(baseline.HeapAlloc)
	sampler.peak.Store(baseline.HeapAlloc)
	go func() {
		defer close(sampler.done)
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		var stats runtime.MemStats
		for {
			runtime.ReadMemStats(&stats)
			for {
				peak := sampler.peak.Load()
				if stats.HeapAlloc <= peak || sampler.peak.CompareAndSwap(peak, stats.HeapAlloc) {
					break
				}
			}
			select {
			case <-sampler.stop:
				return
			case <-ticker.C:
			}
		}
	}()
	return sampler
}

func (sampler *memorySampler) stopSampler() {
	close(sampler.stop)
	<-sampler.done
}

func (sampler *memorySampler) snapshot(store *guard.Guard) MemoryStats {
	peak := int64(sampler.peak.Load())
	baseline := int64(sampler.baseline.Load())
	stats := store.Stats()
	return MemoryStats{
		BaselineHeapBytes: baseline,
		PeakHeapBytes:     peak,
		ExtraHeapBytes:    max(int64(0), peak-baseline),
		CacheResident:     stats.CacheResident,
		MetadataBytes:     stats.MetadataBytes,
		MemoryLimit:       stats.MemoryLimit,
	}
}

func durationMS(duration time.Duration) float64 {
	return float64(duration) / float64(time.Millisecond)
}

func rate(bytes int64, nanos int64) int64 {
	if bytes <= 0 || nanos <= 0 {
		return 0
	}
	return int64(float64(bytes) / (float64(nanos) / float64(time.Second)))
}

func ratio(numerator int64, denominator int64) float64 {
	if denominator == 0 {
		return 0
	}
	return float64(numerator) / float64(denominator)
}

func evaluate(report Report) []Check {
	return []Check{
		{
			Name:   "corruption_missed",
			Passed: report.Corruption.Missed == 0 && report.Corruption.Leaked == 0,
			Detail: fmt.Sprintf("detected=%d missed=%d leaked=%d",
				report.Corruption.Detected, report.Corruption.Missed, report.Corruption.Leaked),
		},
		{
			Name:   "hot_p50",
			Passed: report.HotRead.P50MS <= 20,
			Detail: fmt.Sprintf("read %.3f ms (limit 20 ms)", report.HotRead.P50MS),
		},
		{
			Name:   "hot_verify_p50",
			Passed: report.HotVerify.P50MS <= 20,
			Detail: fmt.Sprintf("file %.3f ms (limit 20 ms)", report.HotVerify.P50MS),
		},
		{
			Name:   "cold_throughput",
			Passed: report.Cold.Ratio >= 0.70,
			Detail: fmt.Sprintf("%.4f (limit >= 0.70)", report.Cold.Ratio),
		},
		{
			Name:   "coverage_traffic",
			Passed: report.Coverage.TrafficReduction >= 0.35,
			Detail: fmt.Sprintf("%.4f (limit >= 0.35)", report.Coverage.TrafficReduction),
		},
		{
			Name:   "extra_memory",
			Passed: report.Memory.ExtraHeapBytes <= 160*mib,
			Detail: fmt.Sprintf("%.2f MiB (limit 160 MiB)", float64(report.Memory.ExtraHeapBytes)/float64(mib)),
		},
	}
}

func allPassed(checks []Check) bool {
	for _, check := range checks {
		if !check.Passed {
			return false
		}
	}
	return true
}
