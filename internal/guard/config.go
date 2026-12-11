package guard

import (
	"fmt"
	"math"
	"runtime"
)

const (
	DefaultMemoryLimit = int64(160 << 20)
	DefaultCacheBytes  = int64(48 << 20)
	DefaultBlockSize   = 128 << 10
)

type Tier uint8

const (
	Hot Tier = iota
	Cold
)

func (tier Tier) String() string {
	switch tier {
	case Hot:
		return "hot"
	case Cold:
		return "cold"
	default:
		return "unknown"
	}
}

type Config struct {
	BlockSize              int
	MemoryLimit            int64
	CacheBytes             int64
	IOBudgetBytesPerSecond int64
	IOBurstBytes           int64
	ScrubWorkers           int
	HotCoverage            float64
	ColdCoverage           float64
}

func DefaultConfig() Config {
	return Config{
		BlockSize:              DefaultBlockSize,
		MemoryLimit:            DefaultMemoryLimit,
		CacheBytes:             DefaultCacheBytes,
		IOBudgetBytesPerSecond: 2 << 30,
		IOBurstBytes:           8 << 20,
		ScrubWorkers:           min(runtime.GOMAXPROCS(0), 8),
		HotCoverage:            1,
		ColdCoverage:           0.65,
	}
}

func (cfg Config) normalized() (Config, error) {
	if cfg.BlockSize <= 0 {
		cfg.BlockSize = DefaultBlockSize
	}
	if cfg.MemoryLimit <= 0 {
		cfg.MemoryLimit = DefaultMemoryLimit
	}
	if cfg.CacheBytes < 0 {
		return Config{}, fmt.Errorf("cache bytes must not be negative")
	}
	if cfg.CacheBytes == 0 {
		cfg.CacheBytes = min(DefaultCacheBytes, cfg.MemoryLimit/2)
	}
	if cfg.IOBudgetBytesPerSecond <= 0 {
		cfg.IOBudgetBytesPerSecond = 2 << 30
	}
	if cfg.IOBurstBytes <= 0 {
		cfg.IOBurstBytes = 8 << 20
	}
	if cfg.IOBurstBytes < int64(cfg.BlockSize) {
		cfg.IOBurstBytes = int64(cfg.BlockSize)
	}
	if cfg.ScrubWorkers <= 0 {
		cfg.ScrubWorkers = min(runtime.GOMAXPROCS(0), 8)
	}
	if cfg.ScrubWorkers < 1 {
		cfg.ScrubWorkers = 1
	}
	if err := validateCoverage(cfg.HotCoverage); err != nil {
		return Config{}, fmt.Errorf("hot coverage: %w", err)
	}
	if err := validateCoverage(cfg.ColdCoverage); err != nil {
		return Config{}, fmt.Errorf("cold coverage: %w", err)
	}

	workerReserve := int64(cfg.ScrubWorkers) * int64(cfg.BlockSize)
	minimum := workerReserve + int64(cfg.BlockSize)
	if cfg.MemoryLimit < minimum {
		return Config{}, fmt.Errorf(
			"memory limit %d is below worker reserve %d", cfg.MemoryLimit, minimum)
	}
	cfg.CacheBytes = min(cfg.CacheBytes, cfg.MemoryLimit-workerReserve)
	return cfg, nil
}

func validateCoverage(coverage float64) error {
	if math.IsNaN(coverage) || math.IsInf(coverage, 0) ||
		coverage < 0 || coverage > 1 {
		return fmt.Errorf("must be within [0, 1]")
	}
	return nil
}
