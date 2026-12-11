package bench

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"layerhandover/internal/catalog"
	"layerhandover/internal/repo"
)

type pullCounters struct {
	bytes            atomic.Int64
	requests         atomic.Int64
	errors           atomic.Int64
	digestMismatches atomic.Int64
	mixed            atomic.Int64
	generationOne    atomic.Int64
	generationTwo    atomic.Int64
}

type pullSnapshot struct {
	Bytes            int64
	Requests         int64
	Errors           int64
	DigestMismatches int64
	Mixed            int64
	GenerationOne    int64
	GenerationTwo    int64
}

func (c *pullCounters) snapshot() pullSnapshot {
	return pullSnapshot{
		Bytes:            c.bytes.Load(),
		Requests:         c.requests.Load(),
		Errors:           c.errors.Load(),
		DigestMismatches: c.digestMismatches.Load(),
		Mixed:            c.mixed.Load(),
		GenerationOne:    c.generationOne.Load(),
		GenerationTwo:    c.generationTwo.Load(),
	}
}

func startPullWorkers(ctx context.Context, active *catalog.Catalog, workers int) (*pullCounters, func()) {
	counters := &pullCounters{}
	runCtx, cancel := context.WithCancel(ctx)
	var group sync.WaitGroup
	for worker := range workers {
		group.Add(1)
		go func(worker int) {
			defer group.Done()
			requestIndex := uint64(worker)
			for {
				if runCtx.Err() != nil {
					return
				}
				requestIndex++
				pullFromPinnedManifest(runCtx, active, counters, requestIndex)
			}
		}(worker)
	}
	return counters, func() {
		cancel()
		group.Wait()
	}
}

func pullFromPinnedManifest(ctx context.Context, active *catalog.Catalog, counters *pullCounters, requestIndex uint64) {
	lease, err := active.Pin()
	if err != nil {
		counters.errors.Add(1)
		return
	}
	defer lease.Release()
	layerCount := lease.LayerCount()
	startSequence := lease.GenerationID()
	var pulled int64
	for offset := range 4 {
		index := int((requestIndex*4 + uint64(offset)*7919) % uint64(layerCount))
		layer, ok := lease.LayerAt(index)
		if !ok {
			counters.errors.Add(1)
			return
		}
		written, err := lease.PullLayer(ctx, io.Discard, layer.Digest)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			counters.errors.Add(1)
			if errors.Is(err, repo.ErrDigestMismatch) {
				counters.digestMismatches.Add(1)
			}
			return
		}
		pulled += written
	}
	if lease.GenerationID() != startSequence {
		counters.mixed.Add(1)
	}
	counters.bytes.Add(pulled)
	counters.requests.Add(1)
	switch startSequence {
	case 1:
		counters.generationOne.Add(1)
	case 2:
		counters.generationTwo.Add(1)
	default:
		counters.mixed.Add(1)
	}
}

func window(before, after pullSnapshot, duration time.Duration) PullWindow {
	bytes := after.Bytes - before.Bytes
	result := PullWindow{
		DurationMS:       float64(duration) / float64(time.Millisecond),
		Bytes:            bytes,
		Requests:         after.Requests - before.Requests,
		Errors:           after.Errors - before.Errors,
		DigestMismatches: after.DigestMismatches - before.DigestMismatches,
		MixedGenerations: after.Mixed - before.Mixed,
		GenerationOne:    after.GenerationOne - before.GenerationOne,
		GenerationTwo:    after.GenerationTwo - before.GenerationTwo,
	}
	if duration > 0 {
		result.ThroughputMiBps = float64(bytes) / duration.Seconds() / (1024 * 1024)
	}
	return result
}

func rate(result PullWindow) float64 {
	if result.DurationMS <= 0 {
		return 0
	}
	return float64(result.Bytes) / (result.DurationMS / 1000)
}
