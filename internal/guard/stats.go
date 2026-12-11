package guard

import "sync/atomic"

type Stats struct {
	Queries          uint64  `json:"queries"`
	ReadBytes        uint64  `json:"read_bytes"`
	ReadBlocks       uint64  `json:"read_blocks"`
	ReadChecks       uint64  `json:"read_checks"`
	ReadCorruptions  uint64  `json:"read_corruptions"`
	CacheHits        uint64  `json:"cache_hits"`
	CacheMisses      uint64  `json:"cache_misses"`
	ScrubBytes       uint64  `json:"scrub_bytes"`
	ScrubBlocks      uint64  `json:"scrub_blocks"`
	ScrubChecks      uint64  `json:"scrub_checks"`
	ScrubCorruptions uint64  `json:"scrub_corruptions"`
	BudgetThrottles  uint64  `json:"budget_throttles"`
	BudgetWaitNanos  uint64  `json:"budget_wait_nanos"`
	RegisteredFiles  int     `json:"registered_files"`
	MetadataBytes    int64   `json:"metadata_bytes"`
	CacheResident    int64   `json:"cache_resident_bytes"`
	MemoryLimit      int64   `json:"memory_limit_bytes"`
	HotCoverage      float64 `json:"hot_coverage"`
	ColdCoverage     float64 `json:"cold_coverage"`
}

func (stats Stats) VerificationBytes() uint64 {
	return stats.ReadBytes + stats.ScrubBytes
}

type counters struct {
	queries          atomic.Uint64
	readBytes        atomic.Uint64
	readBlocks       atomic.Uint64
	readChecks       atomic.Uint64
	readCorruptions  atomic.Uint64
	cacheHits        atomic.Uint64
	cacheMisses      atomic.Uint64
	scrubBytes       atomic.Uint64
	scrubBlocks      atomic.Uint64
	scrubChecks      atomic.Uint64
	scrubCorruptions atomic.Uint64
	budgetThrottles  atomic.Uint64
	budgetWaitNanos  atomic.Uint64
}

func (c *counters) snapshot() Stats {
	return Stats{
		Queries:          c.queries.Load(),
		ReadBytes:        c.readBytes.Load(),
		ReadBlocks:       c.readBlocks.Load(),
		ReadChecks:       c.readChecks.Load(),
		ReadCorruptions:  c.readCorruptions.Load(),
		CacheHits:        c.cacheHits.Load(),
		CacheMisses:      c.cacheMisses.Load(),
		ScrubBytes:       c.scrubBytes.Load(),
		ScrubBlocks:      c.scrubBlocks.Load(),
		ScrubChecks:      c.scrubChecks.Load(),
		ScrubCorruptions: c.scrubCorruptions.Load(),
		BudgetThrottles:  c.budgetThrottles.Load(),
		BudgetWaitNanos:  c.budgetWaitNanos.Load(),
	}
}
