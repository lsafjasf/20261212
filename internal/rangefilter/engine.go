package rangefilter

import (
	"sync"
	"sync/atomic"
	"time"
)

type Config struct {
	TargetFPR          float64
	MemoryLimitBytes   int
	MemTableMaxEntries int
}

func DefaultConfig() Config {
	return Config{
		TargetFPR:          defaultTargetFPR,
		MemoryLimitBytes:   DefaultMemoryLimit,
		MemTableMaxEntries: 1 << 20,
	}
}

type AdjustReport struct {
	Budget            Budget
	Plans             []Parameters
	Generation        uint64
	AppliedFPR        float64
	TheoreticalFPR    float64
	FilterBytes       int
	RebuildDuration   time.Duration
	RebuildDurationMS float64
}

type Engine struct {
	config        Config
	budget        atomic.Pointer[Budget]
	rangeFilter   *RangeFilter
	memTable      *memTable
	metrics       *Metrics
	rebuildMu     sync.Mutex
	nextSegmentID atomic.Uint64
}

func NewEngine(config Config) (*Engine, error) {
	if config.TargetFPR == 0 {
		config.TargetFPR = defaultTargetFPR
	}
	if err := ValidateTargetFPR(config.TargetFPR); err != nil {
		return nil, err
	}
	if config.MemoryLimitBytes <= 0 {
		config.MemoryLimitBytes = DefaultMemoryLimit
	}
	if config.MemTableMaxEntries <= 0 {
		config.MemTableMaxEntries = 1 << 20
	}

	budget := Budget{
		TargetFPR:        config.TargetFPR,
		Generation:       1,
		MemoryLimitBytes: config.MemoryLimitBytes,
	}
	engine := &Engine{
		config:      config,
		rangeFilter: NewRangeFilter(nil, budget),
		memTable:    newMemTable(config.MemTableMaxEntries),
		metrics:     NewMetrics(),
	}
	engine.budget.Store(&budget)
	return engine, nil
}

func DefaultEngine() *Engine {
	engine, err := NewEngine(DefaultConfig())
	if err != nil {
		panic(err)
	}
	return engine
}

func (engine *Engine) Config() Config {
	return engine.config
}

func (engine *Engine) Budget() Budget {
	return *engine.budget.Load()
}

func (engine *Engine) Metrics() *Metrics {
	return engine.metrics
}

func (engine *Engine) Put(key string, value []byte) {
	engine.memTable.Put(Entry{Key: key, Value: value})
}

func (engine *Engine) Delete(key string) {
	engine.memTable.Delete(key)
}

func (engine *Engine) Get(key string) (Entry, bool) {
	engine.metrics.Lookups.Add(1)

	if entry, ok := engine.memTable.Get(key); ok {
		if entry.Deleted {
			return Entry{}, false
		}
		engine.metrics.ExactHits.Add(1)
		return entry, true
	}

	entry, found, _ := engine.lookupInSegments(key)
	return entry, found
}

func (engine *Engine) lookupInSegments(key string) (Entry, bool, LookupResult) {
	segments := engine.Segments()
	var lastResult LookupResult
	for index := len(segments) - 1; index >= 0; index-- {
		segment := segments[index]
		if key < segment.MinKey() || key > segment.MaxKey() {
			continue
		}
		result := segment.Lookup(key)
		lastResult = result
		engine.recordLookup(result)
		if result.Found {
			return result.Entry, true, result
		}
		if result.Entry.Deleted {
			return Entry{}, false, result
		}
	}
	return Entry{}, false, lastResult
}

func (engine *Engine) recordLookup(result LookupResult) {
	if result.RangeRejected {
		engine.metrics.RangeRejected.Add(1)
	}
	if result.FilterNegative {
		engine.metrics.FilterNegative.Add(1)
	}
	if result.BloomPositive {
		engine.metrics.BloomPositive.Add(1)
	}
	if result.Found {
		engine.metrics.ExactHits.Add(1)
	}
	if result.FalsePositive {
		engine.metrics.FalsePositives.Add(1)
	}
}

func (engine *Engine) AddSegment(entries []Entry) (*Segment, error) {
	budget := engine.Budget()
	segmentID := int(engine.nextSegmentID.Add(1)) - 1
	segment, err := newSegment(segmentID, entries, budget)
	if err != nil {
		return nil, err
	}
	segments := engine.rangeFilter.Segments()
	engine.rangeFilter.ReplaceSegments(append(segments, segment))
	return segment, nil
}

func (engine *Engine) FlushMemTable() (*Segment, error) {
	entries := engine.memTable.Flush()
	if len(entries) == 0 {
		return nil, ErrEmptySegment
	}
	return engine.AddSegment(entries)
}

func (engine *Engine) Segments() []*Segment {
	return engine.rangeFilter.Segments()
}

func (engine *Engine) ScanAll(visit func(Entry) bool) {
	engine.rangeFilter.ScanAll(visit)
}

func (engine *Engine) ScanRange(minKey, maxKey string, visit func(Entry) bool) {
	engine.rangeFilter.ScanRange(minKey, maxKey, visit)
}

func (engine *Engine) FilterMemoryBytes() int {
	total := 0
	for _, segment := range engine.Segments() {
		total += segment.FilterMemoryBytes()
	}
	return total
}

func (engine *Engine) AdjustBudget(targetFPR float64) (AdjustReport, error) {
	engine.rebuildMu.Lock()
	defer engine.rebuildMu.Unlock()

	current := engine.Budget()
	nextBudget, err := current.WithTarget(targetFPR)
	if err != nil {
		return AdjustReport{}, err
	}

	segments := engine.Segments()
	plans := make([]Parameters, len(segments))
	started := time.Now()
	for index, segment := range segments {
		plan, err := PlanParameters(segment.Len(), nextBudget.TargetFPR, nextBudget.MemoryLimitBytes, len(segments))
		if err != nil {
			return AdjustReport{}, err
		}
		bloom := NewBloomWithParameters(segment.Len(), int(plan.BitCount), plan.HashCount)
		for _, entry := range segment.Entries() {
			if !entry.Deleted {
				bloom.Add([]byte(entry.Key))
			}
		}
		segment.storeFilter(&FilterState{
			Generation: nextBudget.Generation,
			Budget:     nextBudget,
			Bloom:      bloom,
		})
		plans[index] = plan
	}
	elapsed := time.Since(started)

	engine.budget.Store(&nextBudget)
	engine.metrics.Adjustments.Add(1)
	engine.metrics.RebuildDurationNanos.Add(int64(elapsed))

	theoreticalFPR := 0.0
	for _, plan := range plans {
		if plan.TheoreticalFPR > theoreticalFPR {
			theoreticalFPR = plan.TheoreticalFPR
		}
	}
	return AdjustReport{
		Budget:            nextBudget,
		Plans:             plans,
		Generation:        nextBudget.Generation,
		AppliedFPR:        nextBudget.TargetFPR,
		TheoreticalFPR:    theoreticalFPR,
		FilterBytes:       engine.FilterMemoryBytes(),
		RebuildDuration:   elapsed,
		RebuildDurationMS: float64(elapsed.Nanoseconds()) / 1e6,
	}, nil
}
