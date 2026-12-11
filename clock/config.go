package clock

import (
	"errors"
	"time"
)

const (
	// DefaultCoarseBucket is the maximum extra delay for a batch wakeup while
	// the scheduler is in coarse mode.
	DefaultCoarseBucket = 800 * time.Millisecond
	// DefaultPreciseBucket bounds the quantization error added in precise mode.
	DefaultPreciseBucket = 2 * time.Millisecond
	// DefaultInteractiveSLO is the deadline error budget for interactive work.
	DefaultInteractiveSLO = 20 * time.Millisecond
)

// Config controls wakeup quantization and the service-level objectives used
// for accounting. Durations must be positive and the precise bucket may not
// exceed the interactive SLO.
type Config struct {
	Mode           Mode
	CoarseBucket   time.Duration
	PreciseBucket  time.Duration
	InteractiveSLO time.Duration
	BatchSLO       time.Duration
}

// DefaultConfig returns a configuration that permits low-priority work to be
// deferred by up to 800 ms while preserving a 20 ms interactive budget.
func DefaultConfig() Config {
	return Config{
		Mode:           ModeCoarse,
		CoarseBucket:   DefaultCoarseBucket,
		PreciseBucket:  DefaultPreciseBucket,
		InteractiveSLO: DefaultInteractiveSLO,
		BatchSLO:       DefaultCoarseBucket,
	}
}

func (c Config) withDefaults() Config {
	defaults := DefaultConfig()
	if c.Mode == "" {
		c.Mode = defaults.Mode
	}
	if c.CoarseBucket == 0 {
		c.CoarseBucket = defaults.CoarseBucket
	}
	if c.PreciseBucket == 0 {
		c.PreciseBucket = defaults.PreciseBucket
	}
	if c.InteractiveSLO == 0 {
		c.InteractiveSLO = defaults.InteractiveSLO
	}
	if c.BatchSLO == 0 {
		c.BatchSLO = defaults.BatchSLO
	}
	return c
}

func (c Config) validate() error {
	if !c.Mode.Valid() {
		return errors.New("clock: invalid mode")
	}
	if c.CoarseBucket <= 0 || c.PreciseBucket <= 0 {
		return errors.New("clock: buckets must be positive")
	}
	if c.InteractiveSLO <= 0 || c.BatchSLO <= 0 {
		return errors.New("clock: SLOs must be positive")
	}
	if c.PreciseBucket > c.InteractiveSLO {
		return errors.New("clock: precise bucket exceeds interactive SLO")
	}
	if c.BatchSLO > c.CoarseBucket {
		return errors.New("clock: batch SLO exceeds coarse bucket")
	}
	return nil
}
