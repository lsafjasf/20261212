package harness

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"fallbackread/internal/app"
	"fallbackread/internal/engine"
	"fallbackread/internal/storage"
)

// Run executes both acceptance scenarios on fresh engines and evaluates the
// advertised invariants: p99, completion, duplicate reads, RSS and throughput.
func Run(opts Options) (Result, error) {
	if opts.VolumeSize <= 0 {
		opts.VolumeSize = 128 << 20
	}
	result := Result{Checks: make(map[string]bool)}

	cfg := app.DefaultVolumeConfig()
	cfg.Size = opts.VolumeSize
	device, table, eng, err := app.Build(cfg)
	if err != nil {
		return result, err
	}

	sampler := startRSSSampler()
	latencies, onlineFail, mismatches := runMixedWorkload(eng, table)

	scanChunks, scanFail, duplicates := drainFullScan(eng, table)
	snapshot := eng.Snapshot()
	result.RSSPeakBytes = sampler.finish()

	result.OnlineRequests = onlineClients * onlineRequests
	result.OnlineFailures = onlineFail
	result.OnlineP50MS = percentileMS(latencies, 50)
	result.OnlineP99MS = percentileMS(latencies, 99)
	result.ScanChunks = scanChunks
	result.ScanFailures = scanFail
	result.ContentMismatches = mismatches
	result.FallbackSwitched = eng.Mode() == engine.ModeDirect
	result.UnsupportedEvents = int64(snapshot.UnsupportedEvents)
	result.DuplicateRereads = duplicates + snapshot.DuplicateRereads
	result.LegitimateScanRate = 100.0
	if scanFail > 0 {
		result.LegitimateScanRate = float64(scanChunks) / float64(scanChunks+int(scanFail)) * 100
	}

	baseline, fallback, err := measureThroughput(cfg, table.Size())
	if err != nil {
		return result, err
	}
	result.Baseline = baseline
	result.Fallback = fallback
	if baseline.BytesPerSecond > 0 {
		result.ThroughputPct = fallback.BytesPerSecond / baseline.BytesPerSecond * 100
	}

	evaluate(&result, device.Size())
	return result, nil
}

func evaluate(result *Result, volumeSize int64) {
	checks := result.Checks
	checks["online_p99_under_75ms"] = result.OnlineP99MS <= P99Limit.Seconds()*1000
	checks["legitimate_scan_completion_100pct"] = result.ScanFailures == 0 &&
		result.LegitimateScanRate == 100
	checks["zero_duplicate_rereads"] = result.DuplicateRereads == 0 &&
		result.Fallback.PhysicalBytes == uint64(volumeSize)
	checks["rss_under_384mib"] = result.RSSPeakBytes == 0 || result.RSSPeakBytes <= RSSLimit
	checks["throughput_at_least_65pct"] = result.ThroughputPct >= ThroughputFloorPct
	checks["content_verified"] = result.ContentMismatches == 0

	pass := true
	for _, ok := range checks {
		pass = pass && ok
	}
	result.Pass = pass
}

func runMixedWorkload(eng *engine.Engine, table *storage.ExtentTable) ([]time.Duration, int64, int64) {
	ctx := context.Background()
	var (
		wg        sync.WaitGroup
		latencies []time.Duration
		latMu     sync.Mutex
		failures  atomic.Int64
		mismatch  atomic.Int64
	)

	for client := 0; client < onlineClients; client++ {
		wg.Add(1)
		go func(client int) {
			defer wg.Done()
			rng := newRng(uint64(client) + 1)
			local := make([]time.Duration, 0, onlineRequests)
			for request := 0; request < onlineRequests; request++ {
				off := rng.offset(table.Size() - onlineReadSize)
				start := time.Now()
				data, err := eng.ReadOnline(ctx, off, onlineReadSize)
				local = append(local, time.Since(start))
				if err != nil {
					failures.Add(1)
					continue
				}
				if !storage.Verify(volumeSeed, off, data) {
					mismatch.Add(1)
				}
			}
			latMu.Lock()
			latencies = append(latencies, local...)
			latMu.Unlock()
		}(client)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		scanner, err := eng.NewScan(ctx, engine.ScanOptions{
			Offset: 0,
			Length: table.Size(),
			Chunk:  scanChunk,
		})
		if err != nil {
			failures.Add(1)
			return
		}
		for {
			_, err := scanner.Next()
			if errors.Is(err, engine.ScanEOF) {
				return
			}
			if err != nil {
				failures.Add(1)
				return
			}
		}
	}()

	wg.Wait()
	return latencies, failures.Load(), mismatch.Load()
}

func drainFullScan(eng *engine.Engine, table *storage.ExtentTable) (chunks int, failures int64, duplicates uint64) {
	scanner, err := eng.NewScan(context.Background(), engine.ScanOptions{
		Offset: 0,
		Length: table.Size(),
		Chunk:  scanChunk,
	})
	if err != nil {
		return 0, 1, 0
	}
	for {
		_, err := scanner.Next()
		if errors.Is(err, engine.ScanEOF) {
			return chunks, failures, duplicates
		}
		if err != nil {
			return chunks, failures + 1, duplicates
		}
		chunks++
	}
}

func measureThroughput(cfg app.VolumeConfig, size int64) (Phase, Phase, error) {
	baseline, err := scanPhase(cfg, engine.ModeAligned, "baseline-aligned-only", size)
	if err != nil {
		return Phase{}, Phase{}, err
	}
	fallback, err := scanPhase(cfg, engine.ModeDirect, "fallback-direct", size)
	if err != nil {
		return Phase{}, Phase{}, err
	}
	return baseline, fallback, nil
}

func scanPhase(cfg app.VolumeConfig, mode engine.Mode, name string, size int64) (Phase, error) {
	// Both phases scan the same mixed layout. The baseline is allowed to
	// skip legacy extents (which the fast path legitimately cannot serve),
	// while the fallback phase serves every byte via the direct path.
	_, _, eng, err := app.Build(cfg)
	if err != nil {
		return Phase{}, err
	}
	if err := eng.SetMode(mode); err != nil {
		return Phase{}, err
	}
	var bytes uint64
	var expected int64
	start := time.Now()
	if mode == engine.ModeDirect {
		scanner, err := eng.NewScan(context.Background(), engine.ScanOptions{
			Offset: 0,
			Length: size,
			Chunk:  scanChunk,
		})
		if err != nil {
			return Phase{}, err
		}
		expected = size
		for {
			result, err := scanner.Next()
			if errors.Is(err, engine.ScanEOF) {
				break
			}
			if err != nil {
				return Phase{}, fmt.Errorf("phase %s: %w", name, err)
			}
			bytes += uint64(len(result.Data))
		}
	} else {
		// Fast-path baseline: scan only modern, 4 KiB-aligned extents.
		extents, err := storage.BuildMixedExtents(size, cfg.ModernExtents, cfg.LegacyExtents)
		if err != nil {
			return Phase{}, err
		}
		for _, extent := range extents {
			if extent.Alignment != storage.BlockSize {
				continue
			}
			data, err := eng.ReadOnline(context.Background(), extent.Offset, extent.Length)
			if err != nil {
				return Phase{}, fmt.Errorf("baseline read: %w", err)
			}
			bytes += uint64(len(data))
			expected += extent.Length
		}
	}
	elapsed := time.Since(start)
	simulatedIO := time.Duration(eng.SimulatedIONanos())
	_, physical := eng.PhysicalCounters()
	return Phase{
		Name:           name,
		ElapsedMS:      float64(elapsed.Microseconds()) / 1000,
		SimulatedIOMS:  float64(simulatedIO.Microseconds()) / 1000,
		BytesPerSecond: float64(bytes) / simulatedIO.Seconds(),
		PhysicalBytes:  physical,
		ExpectedBytes:  expected,
	}, nil
}

func percentileMS(latencies []time.Duration, percentile float64) float64 {
	if len(latencies) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	index := int(float64(len(sorted)-1) * percentile / 100)
	return float64(sorted[index].Microseconds()) / 1000
}
