package main

import (
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"uid4/wal/internal/wal"
)

func prepareDirectory(cfg config) (string, func(), error) {
	if cfg.dir != "" {
		if err := os.MkdirAll(cfg.dir, 0o700); err != nil {
			return "", nil, err
		}
		entries, err := os.ReadDir(cfg.dir)
		if err != nil {
			return "", nil, err
		}
		if len(entries) != 0 {
			return "", nil, fmt.Errorf("benchmark directory %s is not empty", cfg.dir)
		}
		return cfg.dir, func() {}, nil
	}
	dir, err := os.MkdirTemp("", "walbench-*")
	if err != nil {
		return "", nil, err
	}
	cleanup := func() {}
	if !cfg.keep {
		cleanup = func() { _ = os.RemoveAll(dir) }
	}
	return dir, cleanup, nil
}

func runBenchmark(cfg config) (*report, error) {
	dir, cleanup, err := prepareDirectory(cfg)
	if err != nil {
		return nil, err
	}
	defer cleanup()

	w, err := wal.Open(dir, wal.Options{
		SegmentBytes: cfg.segmentMiB << 20,
		Layout:       wal.LayoutV1,
	})
	if err != nil {
		return nil, err
	}
	hist := newHistory(w.Status().NextLSN)
	writer := newBatchWriter(w, cfg.payloadBytes, cfg.batchSize, hist)

	for i := 0; i < cfg.warmupBatches; i++ {
		if err := writer.writeBatch(); err != nil {
			return nil, fmt.Errorf("warmup: %w", err)
		}
	}
	runtime.GC()
	debug.FreeOSMemory()

	baselineStartBytes := hist.dataBytes
	baselineStart := time.Now()
	for time.Since(baselineStart) < cfg.baseline {
		if err := writer.writeBatch(); err != nil {
			return nil, fmt.Errorf("baseline write: %w", err)
		}
	}
	baselineElapsed := time.Since(baselineStart)
	baselineBytes := hist.dataBytes - baselineStartBytes
	baselineRate := float64(baselineBytes) / baselineElapsed.Seconds() / (1 << 20)

	baselineRSS := processRSSBytes()
	sampler := startMemorySampler()
	stop := make(chan struct{})
	ready := make(chan struct{})
	writeErr := make(chan error, 1)
	var migrationBytes atomic.Uint64
	var stopped sync.WaitGroup
	stopped.Add(1)
	go func() {
		defer stopped.Done()
		first := true
		for {
			select {
			case <-stop:
				writeErr <- nil
				return
			default:
			}
			if err := writer.writeBatch(); err != nil {
				writeErr <- err
				return
			}
			migrationBytes.Add(uint64(cfg.payloadBytes * cfg.batchSize))
			if first {
				close(ready)
				first = false
			}
		}
	}()

	select {
	case <-ready:
	case err := <-writeErr:
		close(stop)
		stopped.Wait()
		sampler.finish()
		return nil, fmt.Errorf("migration write: %w", err)
	}
	migrationStart := time.Now()
	time.Sleep(cfg.migrationWindow / 2)
	switchStart := time.Now()
	switched, switchErr := w.SwitchLayout(wal.LayoutV2)
	switchElapsed := time.Since(switchStart)
	time.Sleep(cfg.migrationWindow / 2)
	close(stop)
	stopped.Wait()
	migrationElapsed := time.Since(migrationStart)
	writerErr := <-writeErr
	peakRSS := sampler.finish()
	if switchErr != nil {
		return nil, fmt.Errorf("layout switch: %w", switchErr)
	}
	if writerErr != nil {
		return nil, fmt.Errorf("migration write: %w", writerErr)
	}

	migrationRate := float64(migrationBytes.Load()) / migrationElapsed.Seconds() / (1 << 20)
	throughputRatio := 0.0
	if baselineRate > 0 {
		throughputRatio = migrationRate / baselineRate
	}

	targetBytes := cfg.recoveryMiB << 20
	for hist.dataBytes < targetBytes {
		if err := writer.writeBatch(); err != nil {
			return nil, fmt.Errorf("recovery fixture write: %w", err)
		}
	}
	expectedRecords := hist.count
	expectedHash := hist.sum64()
	expectedBytes := hist.dataBytes
	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("close: %w", err)
	}

	actualDigest := fnv.New64a()
	var actualRecords, actualBytes, misreads uint64
	var sawV1, sawV2 bool
	recoveryStart := time.Now()
	info, replayErr := wal.Replay(dir, func(rec wal.Record) error {
		actualRecords++
		actualBytes += uint64(len(rec.Payload))
		var lsnBytes [8]byte
		binary.LittleEndian.PutUint64(lsnBytes[:], rec.LSN)
		if rec.Kind != wal.KindData || len(rec.Payload) < 8 ||
			binary.LittleEndian.Uint64(rec.Payload[:8]) != rec.LSN {
			misreads++
		}
		switch rec.Layout {
		case wal.LayoutV1:
			sawV1 = true
		case wal.LayoutV2:
			sawV2 = true
		default:
			misreads++
		}
		_, _ = actualDigest.Write(lsnBytes[:])
		_, _ = actualDigest.Write(rec.Payload)
		return nil
	})
	recoveryElapsed := time.Since(recoveryStart)

	rollback := uint64(0)
	if expectedRecords > actualRecords {
		rollback = expectedRecords - actualRecords
	}
	hashMatch := replayErr == nil && actualDigest.Sum64() == expectedHash
	bothLayouts := sawV1 && sawV2
	integrityPass := replayErr == nil && rollback == 0 && misreads == 0 &&
		bothLayouts && hashMatch && info.SwitchRecords == 1

	extraRSS := uint64(0)
	if peakRSS > baselineRSS {
		extraRSS = peakRSS - baselineRSS
	}
	recoveryRate := float64(expectedBytes) / recoveryElapsed.Seconds() / (1 << 20)
	report := &report{
		Directory: dir,
		Integrity: integrityReport{
			ExpectedRecords: expectedRecords,
			ReplayedRecords: actualRecords,
			Rollback:        rollback,
			Misreads:        misreads,
			BothLayouts:     bothLayouts,
			HashMatch:       hashMatch,
			SwitchRecords:   info.SwitchRecords,
		},
		Switch: switchReport{
			From:      switched.From.String(),
			To:        switched.To.String(),
			ElapsedMS: float64(switchElapsed.Microseconds()) / 1000,
			LimitMS:   float64(cfg.maxSwitch.Milliseconds()),
		},
		Throughput: throughputReport{
			BaselineMiBPerSec:  baselineRate,
			MigrationMiBPerSec: migrationRate,
			Ratio:              throughputRatio,
			MinimumRatio:       cfg.minThroughput,
		},
		Recovery: recoveryReport{
			Bytes:     expectedBytes,
			Records:   actualRecords,
			ElapsedMS: float64(recoveryElapsed.Microseconds()) / 1000,
			LimitMS:   float64(cfg.maxRecovery.Milliseconds()),
			MiBPerSec: recoveryRate,
		},
		Memory: memoryReport{
			BaselineMiB: float64(baselineRSS) / (1 << 20),
			PeakMiB:     float64(peakRSS) / (1 << 20),
			ExtraMiB:    float64(extraRSS) / (1 << 20),
			LimitMiB:    float64(cfg.maxExtraMemory),
		},
	}
	report.Integrity.Pass = integrityPass
	report.Switch.Pass = switchElapsed <= cfg.maxSwitch &&
		switched.From == wal.LayoutV1 && switched.To == wal.LayoutV2
	report.Throughput.Pass = throughputRatio >= cfg.minThroughput
	report.Recovery.Pass = replayErr == nil && recoveryElapsed <= cfg.maxRecovery &&
		actualBytes == expectedBytes
	report.Memory.Pass = extraRSS <= cfg.maxExtraMemory<<20
	report.Pass = report.Integrity.Pass && report.Switch.Pass && report.Throughput.Pass &&
		report.Recovery.Pass && report.Memory.Pass

	var failures []string
	if !report.Integrity.Pass {
		failures = append(failures, "integrity")
		if replayErr != nil {
			failures = append(failures, replayErr.Error())
		}
	}
	if !report.Switch.Pass {
		failures = append(failures, "switch latency")
	}
	if !report.Throughput.Pass {
		failures = append(failures, "throughput")
	}
	if !report.Recovery.Pass {
		failures = append(failures, "recovery")
	}
	if !report.Memory.Pass {
		failures = append(failures, "extra memory")
	}
	if len(failures) != 0 {
		return report, fmt.Errorf("acceptance failed: %s", strings.Join(failures, ", "))
	}
	return report, nil
}
