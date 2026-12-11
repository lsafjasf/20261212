package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"lsmingest/lsm"
)

const writeP99Budget = 150 * time.Millisecond
const billionKeys = 1_000_000_000
const targetImportMinutes = 40.0

func runMainScenario(root string, p params) (ingest ingestReport, latency latencyReport, space spaceReport, verification verificationReport) {
	dir := filepath.Join(root, "main")
	cfg := lsm.DefaultConfig(dir)
	cfg.EnableBackground = false
	cfg.SyncWAL = p.SyncWAL
	cfg.MemTableMaxBytes = 32 << 20
	db, err := lsm.Open(cfg)
	if err != nil {
		panic(err)
	}

	sampler := startSpaceSampler(db, 2*time.Millisecond)
	writers := startPointWriters(db, p.PointWrites, p.Writers, p.ValueBytes)
	close(writers.barrier)

	started := time.Now()
	ingestResult, err := db.IngestOrderedSource(
		context.Background(),
		newGenerator("ingest", p.Keys, p.ValueBytes, 'I'),
		lsm.IngestOptions{ID: "bench-online-ingest"},
	)
	elapsed := time.Since(started)
	if err != nil {
		panic(err)
	}
	<-writers.done
	samples := append([]time.Duration(nil), writers.samples...)
	peakExtra, peakStaging := sampler.stop()
	verification = verifyLatest(db, p.Keys, p.PointWrites, p.ValueBytes)
	if err := db.Close(); err != nil {
		panic(err)
	}

	rate := float64(ingestResult.Keys) / elapsed.Seconds()
	projectedMinutes := float64(billionKeys) / rate / 60.0
	ingest = ingestReport{
		Keys:                 ingestResult.Keys,
		LogicalBytes:         ingestResult.LogicalBytes,
		SegmentBytes:         ingestResult.SegmentBytes,
		ElapsedSeconds:       elapsed.Seconds(),
		KeysPerSecond:        rate,
		ProjectedBillionMin:  projectedMinutes,
		TargetBillionMinutes: targetImportMinutes,
		Meets40Min:           projectedMinutes <= targetImportMinutes,
	}
	latency = newLatencyReport(samples, writeP99Budget)
	extraRatio := 0.0
	stagingRatio := 0.0
	if ingestResult.LogicalBytes > 0 {
		extraRatio = float64(peakExtra) / float64(ingestResult.LogicalBytes)
		stagingRatio = float64(peakStaging) / float64(ingestResult.LogicalBytes)
	}
	space = spaceReport{
		ImportLogicalBytes: ingestResult.LogicalBytes,
		PeakExtraBytes:     peakExtra,
		PeakStagingBytes:   peakStaging,
		ExtraRatio:         extraRatio,
		StagingRatio:       stagingRatio,
		MaxExtraRatio:      0.12,
		Pass:               extraRatio <= 0.12,
	}
	return ingest, latency, space, verification
}

func setupCompactionDB(dir string, p params) (*lsm.DB, error) {
	cfg := lsm.DefaultConfig(dir)
	cfg.EnableBackground = false
	cfg.SyncWAL = false
	cfg.MemTableMaxBytes = 32 << 20
	db, err := lsm.Open(cfg)
	if err != nil {
		return nil, err
	}
	chunkSize := p.CompactKeys / p.CompactChunks
	if chunkSize <= 0 {
		chunkSize = p.CompactKeys
	}
	for chunk := 0; chunk < p.CompactChunks; chunk++ {
		start := chunk * chunkSize
		count := chunkSize
		if chunk == p.CompactChunks-1 {
			count = p.CompactKeys - start
		}
		if count <= 0 {
			continue
		}
		source := newRangeSource("compact", start, count, p.ValueBytes)
		if _, err := db.IngestOrderedSource(context.Background(), source, lsm.IngestOptions{
			ID: fmt.Sprintf("compact-setup-%02d", chunk),
		}); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	return db, nil
}

func measureCompaction(root string, p params) compactionReport {
	baselineDir := filepath.Join(root, "compaction-baseline")
	baselineDB, err := setupCompactionDB(baselineDir, p)
	if err != nil {
		panic(err)
	}
	baseline, err := baselineDB.CompactAll()
	if err != nil {
		_ = baselineDB.Close()
		panic(err)
	}
	if err := baselineDB.Close(); err != nil {
		panic(err)
	}
	_ = os.RemoveAll(baselineDir)
	baselineRate := float64(baseline.InputKeys) / baseline.Elapsed.Seconds()

	contendedDir := filepath.Join(root, "compaction-contended")
	contendedDB, err := setupCompactionDB(contendedDir, p)
	if err != nil {
		panic(err)
	}
	type compactionResult struct {
		report lsm.CompactReport
		err    error
	}
	resultCh := make(chan compactionResult, 1)
	go func() {
		report, err := contendedDB.CompactAll()
		resultCh <- compactionResult{report: report, err: err}
	}()
	time.Sleep(25 * time.Millisecond)
	if _, err := contendedDB.IngestOrderedSource(
		context.Background(),
		newGenerator("contend", p.ContentionKeys, p.ValueBytes, 'C'),
		lsm.IngestOptions{ID: "compaction-contention-import"},
	); err != nil {
		panic(err)
	}
	contended := <-resultCh
	if contended.err != nil {
		_ = contendedDB.Close()
		panic(contended.err)
	}
	if err := contendedDB.Close(); err != nil {
		panic(err)
	}
	_ = os.RemoveAll(contendedDir)

	contendedRate := float64(contended.report.InputKeys) / contended.report.Elapsed.Seconds()
	ratio := 0.0
	if baselineRate > 0 {
		ratio = contendedRate / baselineRate
	}
	drop := (1 - ratio) * 100
	if drop < 0 {
		drop = 0
	}
	return compactionReport{
		Keys:                   int(contended.report.InputKeys),
		InputBytes:             contended.report.InputBytes,
		BaselineSeconds:        baseline.Elapsed.Seconds(),
		BaselineKeysPerSecond:  baselineRate,
		ContendedSeconds:       contended.report.Elapsed.Seconds(),
		ContendedKeysPerSecond: contendedRate,
		ThroughputRatio:        ratio,
		DegradationPercent:     drop,
		MaxAllowedDropPercent:  25,
		Pass:                   ratio >= 0.75,
	}
}
