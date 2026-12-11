package bench

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sync"
	"time"

	"snapshotreclaim/internal/snapstore"
)

func Run(input Options) (report Report, runErr error) {
	opts := input.normalized()
	started := time.Now()
	if opts.WorkDir == "" {
		dir, err := os.MkdirTemp("", "snapreclaim-*")
		if err != nil {
			return report, err
		}
		opts.WorkDir = dir
	}
	if err := os.RemoveAll(opts.WorkDir); err != nil {
		return report, err
	}
	if err := os.MkdirAll(opts.WorkDir, 0o755); err != nil {
		return report, err
	}
	if !opts.KeepWorkdir {
		defer os.RemoveAll(opts.WorkDir)
	}

	cfg := snapstore.DefaultConfig(opts.WorkDir)
	cfg.SyncWrites = opts.SyncWrites
	cfg.DisableAutoReclaim = true
	cfg.ReclaimBatchSize = opts.BatchSize
	cfg.ReclaimBatchDelay = opts.BatchDelay
	cfg.ObserverTimeout = opts.ObserverTimeout
	cfg.CleanupDeadline = opts.Deadline
	store, err := snapstore.Open(cfg)
	if err != nil {
		return report, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = store.Close()
		}
	}()

	setupStarted := time.Now()
	stable := make(map[string]string, opts.ActiveKeyCount)
	stableKeys := make([]string, 0, opts.ActiveKeyCount)
	initialBatch := make(map[string][]byte, opts.ActiveKeyCount)
	for i := 0; i < opts.ActiveKeyCount; i++ {
		key := fmtKey("stable", i)
		value := makePayload(key, opts.BlockBytes, opts.Seed)
		initialBatch[key] = value
		stable[key] = string(value)
		stableKeys = append(stableKeys, key)
	}
	if err := store.PutBatch(initialBatch); err != nil {
		return report, err
	}
	for i := 0; i < opts.SnapshotCount; i++ {
		snapshotID := fmt.Sprintf("snap-%05d", i)
		batch := make(map[string][]byte, opts.BlocksPerSnapshot)
		keys := make([]string, 0, opts.BlocksPerSnapshot)
		for block := 0; block < opts.BlocksPerSnapshot; block++ {
			key := fmt.Sprintf("%s-block-%02d", snapshotID, block)
			batch[key] = makePayload(key, opts.BlockBytes, opts.Seed+int64(i*97+block))
			keys = append(keys, key)
		}
		if err := store.PutBatch(batch); err != nil {
			return report, err
		}
		if _, err := store.CreateSnapshot(snapshotID, 0); err != nil {
			return report, err
		}
		if err := store.DeleteBatch(keys); err != nil {
			return report, err
		}
	}
	setupElapsed := time.Since(setupStarted).Seconds()
	initialFiles, initialBytes, err := blockIDs(opts.WorkDir)
	if err != nil {
		return report, err
	}
	_ = initialFiles

	baselineReaders := startReaders(store, stableKeys, opts.ReaderCount, opts.Seed+101)
	baseline, baselineErrors := measureBackground(store, stableKeys, opts, time.Duration(opts.BaselineSeconds*float64(time.Second)))
	baselineReaderResult := baselineReaders.stop()

	var retiredObserver *snapstore.Snapshot
	if opts.SnapshotCount > 0 {
		retiredObserver, err = store.Acquire("snap-00000")
		if err != nil {
			return report, fmt.Errorf("acquire pre-retire observer: %w", err)
		}
	}
	retireStarted := time.Now()
	for i := 0; i < opts.SnapshotCount; i++ {
		if err := store.Retire(fmt.Sprintf("snap-%05d", i), "manual"); err != nil {
			return report, err
		}
	}
	exitElapsed := time.Since(retireStarted).Seconds()

	retiredObserverErrors := scanRetiredObserver(retiredObserver)
	if retiredObserver != nil {
		_ = retiredObserver.Close()
	}
	retiredReadable, retiredErrors := probeRetired(store, opts.SnapshotCount)
	cleanupCtx, cancel := context.WithTimeout(context.Background(), opts.Deadline)
	type cleanupResult struct {
		elapsed time.Duration
		stats   snapstore.ReclaimStats
		err     error
	}
	reclaimDone := make(chan cleanupResult, 1)
	go func() {
		begin := time.Now()
		stats, reclaimErr := store.ReclaimAll(cleanupCtx, snapstore.ReclaimOptions{
			PlanID:          "cumulative",
			BatchSize:       opts.BatchSize,
			BatchDelay:      opts.BatchDelay,
			ObserverTimeout: opts.ObserverTimeout,
			IncludeOrphans:  true,
		})
		reclaimDone <- cleanupResult{elapsed: time.Since(begin), stats: stats, err: reclaimErr}
	}()

	readers := startReaders(store, stableKeys, opts.ReaderCount, opts.Seed)
	type backgroundResult struct {
		throughput Throughput
		errors     []string
	}
	backgroundDone := make(chan backgroundResult, 1)
	go func() {
		throughput, errs := measureBackground(store, stableKeys, opts, time.Duration(opts.BaselineSeconds*float64(time.Second)))
		backgroundDone <- backgroundResult{throughput: throughput, errors: errs}
	}()
	cleanup := <-reclaimDone
	cleanupElapsed := cleanup.elapsed.Seconds()
	reclaimStats := cleanup.stats
	reclaimErr := cleanup.err
	cancel()
	readerResult := readers.stop()
	backgroundResultValue := <-backgroundDone
	background := backgroundResultValue.throughput
	backgroundErrors := backgroundResultValue.errors

	finalFiles, finalBytes, finalErr := blockIDs(opts.WorkDir)
	if finalErr != nil {
		return report, finalErr
	}
	_ = finalFiles
	activeErrors := verifyActive(store, stable)
	statsBeforeClose, statsErr := store.Stats()
	if statsErr != nil {
		return report, statsErr
	}
	if err := store.Close(); err != nil {
		return report, err
	}
	closed = true
	expiredCheck, restartCheck, restartErr := runRestartProbe(opts, cfg, stable)
	if restartErr != nil {
		return report, restartErr
	}

	latency := summarizeLatency(readerResult.samples)
	readerErrors := append([]string(nil), readerResult.errors...)
	readerErrors = append(readerErrors, baselineReaderResult.errors...)
	readerErrors = append(readerErrors, baselineErrors...)
	readerErrors = append(readerErrors, backgroundErrors...)
	readerErrors = append(readerErrors, activeErrors...)
	readerErrors = append(readerErrors, retiredErrors...)

	space := SpaceMetrics{
		ActiveLogicalBytes:    statsBeforeClose.ActiveLogicalBytes,
		EligibleSnapshotBytes: reclaimStats.CandidateBytes,
		InitialBlockBytes:     initialBytes,
		FinalBlockBytes:       finalBytes,
	}
	space.FreedBlockBytes = initialBytes - finalBytes
	if space.EligibleSnapshotBytes > 0 {
		space.ReclaimRatio = float64(space.FreedBlockBytes) / float64(space.EligibleSnapshotBytes)
	}
	backgroundRatio := ratio(background.OpsPerSecond, baseline.OpsPerSecond)
	metrics := Metrics{
		WallElapsedSeconds:       time.Since(started).Seconds(),
		SetupElapsedSeconds:      setupElapsed,
		ExitElapsedSeconds:       exitElapsed,
		CleanupElapsedSeconds:    cleanupElapsed,
		SnapshotCount:            opts.SnapshotCount,
		ReadSamplesDuringCleanup: latency.Count,
		ReadLatency:              latency,
		BackgroundBaseline:       baseline,
		BackgroundDuringCleanup:  background,
		BackgroundOpsRatio:       backgroundRatio,
		BackgroundDropRatio:      1 - backgroundRatio,
		Space:                    space,
		ReclaimerTotals:          reclaimStats,
		StoreStatsBeforeClose:    statsBeforeClose,
	}

	checks := map[string]Check{}
	checks["reader_errors_zero"] = Check{Passed: len(readerErrors) == 0, Detail: map[string]any{
		"count": len(readerErrors), "first": firstStrings(readerErrors, 5),
	}}
	checks["active_data_disappearance_zero"] = Check{Passed: len(activeErrors) == 0, Detail: map[string]any{
		"errors": firstStrings(activeErrors, 5), "count": len(activeErrors),
	}}
	retiredCheckErrors := append(append([]string(nil), retiredObserverErrors...), retiredErrors...)
	checks["retired_snapshot_readable_zero"] = Check{Passed: len(retiredCheckErrors) == 0 && retiredReadable == 0, Detail: map[string]any{
		"count": len(retiredCheckErrors), "errors": firstStrings(retiredCheckErrors, 5),
		"new_reads": retiredReadable,
	}}
	checks["expired_snapshot_resurrection_zero"] = expiredCheck
	checks["reclaim_ratio_at_least_95_percent"] = Check{
		Passed: space.ReclaimRatio >= opts.ReclaimRatioLimit,
		Detail: map[string]any{
			"ratio": space.ReclaimRatio, "limit": opts.ReclaimRatioLimit,
			"eligible_bytes": space.EligibleSnapshotBytes, "freed_bytes": space.FreedBlockBytes,
			"initial_block_bytes": initialBytes, "final_block_bytes": finalBytes,
		},
	}
	cleanupPassed := reclaimErr == nil && cleanupElapsed <= opts.Deadline.Seconds()
	cleanupDetail := map[string]any{"elapsed_seconds": cleanupElapsed, "limit_seconds": opts.Deadline.Seconds()}
	if reclaimErr != nil {
		cleanupDetail["error"] = reclaimErr.Error()
	}
	checks["cleanup_within_6_minutes"] = Check{Passed: cleanupPassed, Detail: cleanupDetail}
	checks["read_p95_within_140_ms"] = Check{
		Passed: latency.Count > 0 && latency.P95MS <= opts.P95LimitMS,
		Detail: map[string]any{"latency": latency, "limit_ms": opts.P95LimitMS},
	}
	checks["background_throughput_drop_within_35_percent"] = Check{
		Passed: backgroundRatio >= opts.BackgroundRatioLimit,
		Detail: map[string]any{
			"baseline": baseline, "during_cleanup": background,
			"ops_ratio": backgroundRatio, "drop_ratio": 1 - backgroundRatio,
			"minimum_ratio": opts.BackgroundRatioLimit,
		},
	}
	checks["restart_recovery_completes"] = restartCheck

	report = Report{OK: true, Options: opts, Checks: checks, Metrics: metrics}
	for _, check := range checks {
		if !check.Passed {
			report.OK = false
			break
		}
	}
	return report, nil
}

func ratio(value, baseline float64) float64 {
	if baseline <= 0 {
		return 0
	}
	if value > baseline {
		return 1
	}
	return value / baseline
}

func probeRetired(store *snapstore.Store, count int) (int, []string) {
	readable := 0
	var errs []string
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("snap-%05d", i)
		handle, err := store.Acquire(id)
		if err == nil {
			readable++
			_ = handle.Close()
			continue
		}
		if !errors.Is(err, snapstore.ErrSnapshotRetired) && !errors.Is(err, snapstore.ErrSnapshotNotFound) {
			errs = append(errs, fmt.Sprintf("%s: %v", id, err))
		}
	}
	return readable, errs
}

func scanRetiredObserver(handle *snapstore.Snapshot) []string {
	if handle == nil {
		return nil
	}
	var errs []string
	err := handle.Scan(func(key string, value []byte) error {
		if len(value) == 0 {
			errs = append(errs, fmt.Sprintf("%s: empty value", key))
		}
		return nil
	})
	if err != nil {
		errs = append(errs, err.Error())
	}
	return errs
}

func verifyActive(store *snapstore.Store, expected map[string]string) []string {
	var errs []string
	for key, want := range expected {
		got, err := store.Get(key)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", key, err))
			continue
		}
		if string(got) != want {
			errs = append(errs, fmt.Sprintf("%s: content mismatch", key))
		}
	}
	return errs
}

func firstStrings(values []string, limit int) []string {
	if len(values) < limit {
		limit = len(values)
	}
	return append([]string(nil), values[:limit]...)
}

type readerGroup struct {
	stopCh chan struct{}
	wg     sync.WaitGroup
	mu     sync.Mutex
	result readerResult
}

type readerResult struct {
	samples []float64
	errors  []string
}

func startReaders(store *snapstore.Store, keys []string, count int, seed int64) *readerGroup {
	group := &readerGroup{stopCh: make(chan struct{})}
	group.wg.Add(count)
	for worker := 0; worker < count; worker++ {
		go func(worker int) {
			defer group.wg.Done()
			rng := rand.New(rand.NewSource(seed + int64(worker)*7919))
			samples := make([]float64, 0, 4096)
			var errs []string
			for {
				select {
				case <-group.stopCh:
					group.mu.Lock()
					group.result.samples = append(group.result.samples, samples...)
					group.result.errors = append(group.result.errors, errs...)
					group.mu.Unlock()
					return
				default:
				}
				key := keys[rng.Intn(len(keys))]
				begin := time.Now()
				if _, err := store.Get(key); err != nil {
					if len(errs) < 10 {
						errs = append(errs, fmt.Sprintf("reader %d %s: %v", worker, key, err))
					}
				}
				samples = append(samples, float64(time.Since(begin).Microseconds())/1000)
			}
		}(worker)
	}
	return group
}

func (g *readerGroup) stop() readerResult {
	close(g.stopCh)
	g.wg.Wait()
	return g.result
}
