package fdguard

import (
	"context"
	"errors"
	"math"
	"os"
	"strings"
	"sync"
	"time"
)

var (
	ErrPressure = errors.New("file descriptor pressure: admission deadline exceeded")
	ErrDeferred = errors.New("low-priority file task deferred")
	ErrClosed   = errors.New("file descriptor governor is closed")
)

type Priority uint8

const (
	PriorityLow Priority = iota
	PriorityHigh
)

func ParsePriority(value string) Priority {
	if strings.EqualFold(strings.TrimSpace(value), "low") {
		return PriorityLow
	}
	return PriorityHigh
}

type Options struct {
	BaselineFDs      int
	MaxRatio         float64
	MinHeadroom      int
	AbsoluteLimit    int
	HighReserve      int
	MaxConnections   int
	LowPriorityWait  time.Duration
	HighPriorityWait time.Duration
	SampleInterval   time.Duration
	FDCount          func() (int, error)
}

type Governor struct {
	baseline       int
	cap            int
	highReserve    int
	maxConnections int
	lowWait        time.Duration
	highWait       time.Duration
	sampleInterval time.Duration
	fdCount        func() (int, error)
	absoluteLimit  int

	mu           sync.Mutex
	sampledFDs   int
	externalFDs  int
	activeConns  int
	held         int
	opening      int
	peak         int
	waitingHigh  int
	waitingLow   int
	highOpens    uint64
	lowOpens     uint64
	highFailures uint64
	lowFailures  uint64
	deferredLow  uint64
	closed       bool
	notify       chan struct{}
	stop         chan struct{}
	done         chan struct{}
	startOnce    sync.Once
	closeOnce    sync.Once
}

type Stats struct {
	BaselineFDs    int
	CapFDs         int
	CapRatio       float64
	SampledFDs     int
	EstimatedFDs   int
	PeakFDs        int
	PeakRatio      float64
	ExternalFDs    int
	ActiveConns    int
	MaxConnections int
	HandlesInUse   int
	Opening        int
	HighOpens      uint64
	LowOpens       uint64
	HighFailures   uint64
	LowFailures    uint64
	LowDeferred    uint64
	WaitingHigh    int
	WaitingLow     int
	HighReserve    int
}

func New(opts Options) (*Governor, error) {
	ratio := opts.MaxRatio
	if ratio <= 0 || ratio > 1.2 {
		ratio = 1.2
	}
	if ratio < 1.01 {
		ratio = 1.01
	}
	fdCount := opts.FDCount
	if fdCount == nil {
		fdCount = countProcessFDs
	}
	sampled, err := fdCount()
	if err != nil && opts.BaselineFDs <= 0 {
		return nil, err
	}
	if sampled < 0 {
		sampled = 0
	}

	baseline := opts.BaselineFDs
	if baseline <= 0 {
		headroom := opts.MinHeadroom
		if headroom <= 0 {
			headroom = 256
		}
		baseline = int(math.Ceil(float64(headroom)/(ratio-1) - 1e-9))
	}
	if baseline < sampled {
		baseline = sampled
	}
	if baseline < 1 {
		baseline = 1
	}

	capFDs := int(math.Floor(float64(baseline)*ratio + 1e-9))
	if capFDs < baseline {
		capFDs = baseline
	}
	if opts.AbsoluteLimit > 0 && capFDs > opts.AbsoluteLimit {
		capFDs = opts.AbsoluteLimit
	}

	g := &Governor{
		baseline:       baseline,
		cap:            capFDs,
		lowWait:        opts.LowPriorityWait,
		highWait:       opts.HighPriorityWait,
		sampleInterval: opts.SampleInterval,
		fdCount:        fdCount,
		absoluteLimit:  opts.AbsoluteLimit,
		sampledFDs:     sampled,
		peak:           sampled,
		notify:         make(chan struct{}),
		stop:           make(chan struct{}),
		done:           make(chan struct{}),
	}
	if g.lowWait <= 0 {
		g.lowWait = 2 * time.Second
	}
	if g.highWait <= 0 {
		g.highWait = 500 * time.Millisecond
	}
	if g.sampleInterval <= 0 {
		g.sampleInterval = 50 * time.Millisecond
	}

	headroom := capFDs - baseline
	g.highReserve = opts.HighReserve
	if g.highReserve <= 0 {
		g.highReserve = maxInt(1, int(math.Ceil(float64(headroom)/5)))
	}
	if g.highReserve > headroom {
		g.highReserve = maxInt(0, headroom)
	}
	g.maxConnections = opts.MaxConnections
	if g.maxConnections <= 0 {
		g.maxConnections = maxInt(1, headroom-g.highReserve)
	}
	if g.maxConnections > headroom && headroom > 0 {
		g.maxConnections = headroom
	}
	return g, nil
}

func (g *Governor) Start() {
	g.startOnce.Do(func() {
		go func() {
			defer close(g.done)
			g.sampleNow()
			ticker := time.NewTicker(g.sampleInterval)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					g.sampleNow()
				case <-g.stop:
					return
				}
			}
		}()
	})
}

func (g *Governor) Close() {
	g.closeOnce.Do(func() {
		g.mu.Lock()
		g.closed = true
		g.signalLocked()
		g.mu.Unlock()
		close(g.stop)
	})
}

func (g *Governor) sampleNow() {
	g.mu.Lock()
	tracked := g.activeConns + g.held + g.opening
	g.mu.Unlock()

	sampled, err := g.fdCount()
	if err != nil || sampled < 0 {
		return
	}

	g.mu.Lock()
	g.sampledFDs = sampled
	g.externalFDs = maxInt(0, sampled-g.baseline-tracked)
	if sampled > g.peak {
		g.peak = sampled
	}
	g.signalLocked()
	g.mu.Unlock()
}

func (g *Governor) estimateLocked() int {
	return g.baseline + g.externalFDs + g.activeConns + g.held + g.opening
}

func (g *Governor) updatePeakLocked(candidate int) {
	if candidate > g.peak {
		g.peak = candidate
	}
}

func (g *Governor) signalLocked() {
	close(g.notify)
	g.notify = make(chan struct{})
}

func (g *Governor) Stats() Stats {
	g.mu.Lock()
	defer g.mu.Unlock()
	estimated := g.estimateLocked()
	return Stats{
		BaselineFDs:    g.baseline,
		CapFDs:         g.cap,
		CapRatio:       float64(g.cap) / float64(g.baseline),
		SampledFDs:     g.sampledFDs,
		EstimatedFDs:   estimated,
		PeakFDs:        g.peak,
		PeakRatio:      float64(g.peak) / float64(g.baseline),
		ExternalFDs:    g.externalFDs,
		ActiveConns:    g.activeConns,
		MaxConnections: g.maxConnections,
		HandlesInUse:   g.held,
		Opening:        g.opening,
		HighOpens:      g.highOpens,
		LowOpens:       g.lowOpens,
		HighFailures:   g.highFailures,
		LowFailures:    g.lowFailures,
		LowDeferred:    g.deferredLow,
		WaitingHigh:    g.waitingHigh,
		WaitingLow:     g.waitingLow,
		HighReserve:    g.highReserve,
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func (g *Governor) OpenFile(ctx context.Context, priority Priority, opener func() (*os.File, error)) (*Lease, error) {
	if err := g.acquire(ctx, priority); err != nil {
		return nil, err
	}
	file, err := opener()

	g.mu.Lock()
	g.opening--
	if err != nil {
		if priority == PriorityHigh {
			g.highFailures++
		} else {
			g.lowFailures++
		}
		g.signalLocked()
		g.mu.Unlock()
		return nil, err
	}
	g.held++
	if priority == PriorityHigh {
		g.highOpens++
	} else {
		g.lowOpens++
	}
	estimated := g.estimateLocked()
	g.updatePeakLocked(estimated)
	g.mu.Unlock()
	return &Lease{governor: g, file: file}, nil
}
