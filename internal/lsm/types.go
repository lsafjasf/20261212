package lsm

import (
	"errors"
	"fmt"
	"time"
)

var (
	ErrClosed    = errors.New("lsm: engine is closed")
	ErrTempSpace = errors.New("lsm: temporary-space budget exceeded")
)

type Mode string

const (
	ModeAuto          Mode = "auto"
	ModeNormal        Mode = "normal"
	ModePrefixReclaim Mode = "prefix-reclaim"
)

type Options struct {
	Dir                     string
	MemtableBytes           int
	TargetFileBytes         int64
	MaxFiles                int
	PrefixBytes             int
	HighCardinalityPrefixes int
	ShortKeyBytes           int
	Mode                    Mode
	SyncWrites              bool
	TempSpaceRatio          float64
}

func DefaultOptions(dir string) Options {
	return Options{
		Dir:                     dir,
		MemtableBytes:           256 << 10,
		TargetFileBytes:         512 << 10,
		MaxFiles:                16,
		PrefixBytes:             2,
		HighCardinalityPrefixes: 1024,
		ShortKeyBytes:           32,
		Mode:                    ModeAuto,
		TempSpaceRatio:          0.12,
	}
}

func (o *Options) normalize() error {
	if o.Dir == "" {
		return errors.New("lsm: empty data directory")
	}
	if o.MemtableBytes <= 0 {
		o.MemtableBytes = 256 << 10
	}
	if o.TargetFileBytes <= 0 {
		o.TargetFileBytes = 512 << 10
	}
	if o.MaxFiles <= 1 {
		o.MaxFiles = 16
	}
	if o.PrefixBytes <= 0 {
		o.PrefixBytes = 2
	}
	if o.PrefixBytes > 8 {
		o.PrefixBytes = 8
	}
	if o.HighCardinalityPrefixes <= 0 {
		o.HighCardinalityPrefixes = 1024
	}
	if o.ShortKeyBytes <= 0 {
		o.ShortKeyBytes = 32
	}
	switch o.Mode {
	case "", ModeAuto:
		o.Mode = ModeAuto
	case ModeNormal, ModePrefixReclaim:
	default:
		return fmt.Errorf("lsm: unknown mode %q", o.Mode)
	}
	if o.TempSpaceRatio <= 0 || o.TempSpaceRatio >= 1 {
		o.TempSpaceRatio = 0.12
	}
	return nil
}

type CompactionResult struct {
	InputFiles    int
	OutputFiles   int
	InputBytes    int64
	OutputBytes   int64
	Dropped       int
	Duration      time.Duration
	TempPeak      int64
	PrefixReclaim bool
}

func (r CompactionResult) Throughput() float64 {
	if r.Duration <= 0 {
		return 0
	}
	return float64(r.InputBytes) / r.Duration.Seconds()
}

type Stats struct {
	Seq                   uint64
	Files                 int
	FilesByLevel          []int
	LogicalBytes          int64
	PhysicalBytes         int64
	SpaceAmplification    float64
	DistinctPrefixes      int
	AverageKeyBytes       float64
	PrefixReclaim         bool
	TempPeakBytes         int64
	TempPeakRatio         float64
	MaxFilesObserved      int
	Compactions           uint64
	CompactionInputBytes  uint64
	CompactionOutputBytes uint64
	CompactionDuration    time.Duration
}

func (s Stats) CompactionThroughput() float64 {
	if s.CompactionDuration <= 0 {
		return 0
	}
	return float64(s.CompactionInputBytes) / s.CompactionDuration.Seconds()
}
