package gate

import (
	"math"
	"sync/atomic"
	"time"
)

type runState struct {
	id                uint64
	candidate         *Version
	startedAt         time.Time
	baselineP99       time.Duration
	baselineN         int
	baselineCPUPerReq float64
	cpuStart          float64
	prodAtStart       uint64
	sampleRate        float64

	open        atomic.Bool
	calibrating atomic.Bool
	sampler     atomic.Uint64

	prodRequests    atomic.Uint64
	prodErrors      atomic.Uint64
	candidateCalls  atomic.Uint64
	candidateFailed atomic.Uint64
	candidateErrors atomic.Uint64
	candidatePanics atomic.Uint64
	mismatches      atomic.Uint64
	dropped         atomic.Uint64

	prodLatency *DurationWindow
	calLatency  *DurationWindow
	candLatency *DurationWindow
}

func newRun(id uint64, candidate *Version, baselineP99 time.Duration, baselineN int,
	baselineCPUPerReq, cpuStart float64, prodAtStart uint64, sampleRate float64) *runState {
	r := &runState{
		id:                id,
		candidate:         candidate,
		startedAt:         time.Now(),
		baselineP99:       baselineP99,
		baselineN:         baselineN,
		baselineCPUPerReq: baselineCPUPerReq,
		cpuStart:          cpuStart,
		prodAtStart:       prodAtStart,
		sampleRate:        sampleRate,
		prodLatency:       NewDurationWindow(4096),
		calLatency:        NewDurationWindow(4096),
		candLatency:       NewDurationWindow(4096),
	}
	if baselineP99 > 0 && baselineCPUPerReq > 0 {
		r.open.Store(true)
	} else {
		r.calibrating.Store(true)
	}
	return r
}

func (r *runState) sampled() bool {
	if !r.open.Load() || r.sampleRate <= 0 {
		return false
	}
	if r.sampleRate >= 1 {
		return true
	}
	step := uint64(math.Round(1 / r.sampleRate))
	if step < 1 {
		step = 1
	}
	n := r.sampler.Add(1)
	return (n-1)%step == 0
}

func (r *runState) averages(now time.Time) (elapsed time.Duration, samples, errors uint64) {
	elapsed = now.Sub(r.startedAt)
	samples = r.candidateCalls.Load()
	errors = r.candidateFailed.Load()
	return
}
