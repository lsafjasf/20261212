package gate

import "time"

type Config struct {
	Limits           Limits
	SampleRate       float64
	ShadowWorkers    int
	ShadowQueue      int
	ShadowTimeout    time.Duration
	RollbackDeadline time.Duration
	MaxBodyBytes     int
	EvalInterval     time.Duration
	CalibrationTick  time.Duration
	CPUReader        CPUReader
}

func DefaultConfig() Config {
	return Config{
		Limits:           DefaultLimits(),
		SampleRate:       0.02,
		ShadowWorkers:    2,
		ShadowQueue:      2048,
		ShadowTimeout:    2 * time.Second,
		RollbackDeadline: 2 * time.Second,
		MaxBodyBytes:     1 << 20,
		EvalInterval:     250 * time.Millisecond,
		CalibrationTick:  500 * time.Millisecond,
		CPUReader:        processCPUReader{},
	}
}

func (c Config) normalized() Config {
	d := DefaultConfig()
	if c.Limits.MinSamples == 0 {
		c.Limits.MinSamples = d.Limits.MinSamples
	}
	if c.Limits.ErrorBudget == 0 {
		c.Limits.ErrorBudget = d.Limits.ErrorBudget
	}
	if c.Limits.P99Uplift == 0 {
		c.Limits.P99Uplift = d.Limits.P99Uplift
	}
	if c.Limits.CPUBudget == 0 {
		c.Limits.CPUBudget = d.Limits.CPUBudget
	}
	if c.Limits.MaxDuration == 0 {
		c.Limits.MaxDuration = d.Limits.MaxDuration
	}
	if c.SampleRate <= 0 || c.SampleRate > 1 {
		c.SampleRate = d.SampleRate
	}
	if c.ShadowWorkers < 1 {
		c.ShadowWorkers = d.ShadowWorkers
	}
	if c.ShadowQueue < 1 {
		c.ShadowQueue = d.ShadowQueue
	}
	if c.ShadowTimeout <= 0 {
		c.ShadowTimeout = d.ShadowTimeout
	}
	if c.RollbackDeadline <= 0 {
		c.RollbackDeadline = d.RollbackDeadline
	}
	if c.MaxBodyBytes <= 0 {
		c.MaxBodyBytes = d.MaxBodyBytes
	}
	if c.EvalInterval <= 0 {
		c.EvalInterval = d.EvalInterval
	}
	if c.CalibrationTick <= 0 {
		c.CalibrationTick = d.CalibrationTick
	}
	if c.CPUReader == nil {
		c.CPUReader = d.CPUReader
	}
	return c
}
