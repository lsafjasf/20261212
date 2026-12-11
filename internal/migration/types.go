package migration

import "time"

const (
	SwitchBudget          = 11 * time.Second
	BillionVectorBudget   = 36 * time.Minute
	QueryP95Budget        = 160 * time.Millisecond
	DefaultBackgroundLoad = 0.50
)

type State int32

const (
	StateIdle State = iota
	StateBackfill
	StateCatchup
	StateDualWrite
	StateComplete
	StateFailed
)

func (s State) String() string {
	switch s {
	case StateIdle:
		return "idle"
	case StateBackfill:
		return "backfill"
	case StateCatchup:
		return "catchup"
	case StateDualWrite:
		return "dual-write"
	case StateComplete:
		return "complete"
	case StateFailed:
		return "failed"
	default:
		return "unknown"
	}
}

type Config struct {
	BatchSize           int
	BackgroundShare     float64
	LinkBytesPerSecond  float64
	ProbeCount          int
	ProbeK              int
	MaxCatchupLag       int
	CatchupPollInterval time.Duration
}

func (c Config) withDefaults() Config {
	if c.BatchSize <= 0 {
		c.BatchSize = 32_768
	}
	if c.BackgroundShare <= 0 || c.BackgroundShare > 1 {
		c.BackgroundShare = DefaultBackgroundLoad
	}
	if c.ProbeCount <= 0 {
		c.ProbeCount = 64
	}
	if c.ProbeK <= 0 {
		c.ProbeK = 10
	}
	if c.MaxCatchupLag <= 0 {
		c.MaxCatchupLag = 1_024
	}
	if c.CatchupPollInterval <= 0 {
		c.CatchupPollInterval = time.Millisecond
	}
	return c
}

func (c Config) backgroundBytesPerSecond() float64 {
	if c.LinkBytesPerSecond <= 0 {
		return 0
	}
	return c.LinkBytesPerSecond * c.BackgroundShare
}

type Report struct {
	SourceVectors            int
	DestinationVectors       int
	BackfillDuration         time.Duration
	CatchupDuration          time.Duration
	SwitchDuration           time.Duration
	TotalDuration            time.Duration
	VectorsPerSecond         float64
	ProjectedBillion         time.Duration
	DigestEqual              bool
	ProbeQueries             int
	HitSetDiff               int
	DuplicateResults         int
	BackgroundBytesPerSecond float64
}

func (r Report) SwitchWithinBudget() bool {
	return r.SwitchDuration <= SwitchBudget
}

func (r Report) BillionWithinBudget() bool {
	return r.ProjectedBillion > 0 && r.ProjectedBillion <= BillionVectorBudget
}
