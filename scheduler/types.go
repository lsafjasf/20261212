package scheduler

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const MaxWorkers = 2

var (
	ErrDuplicateJob = errors.New("job id already submitted")
	ErrClosed       = errors.New("scheduler is closed")
	ErrNotStarted   = errors.New("scheduler is not started")
	ErrInvalidScope = errors.New("invalid inheritance scope")
)

type Priority int8

const (
	PriorityHigh Priority = iota
	PriorityNormal
	PriorityLow
)

func (p Priority) String() string {
	switch p {
	case PriorityHigh:
		return "high"
	case PriorityNormal:
		return "normal"
	case PriorityLow:
		return "low"
	default:
		return "unknown"
	}
}

func ParsePriority(value string) (Priority, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "high":
		return PriorityHigh, nil
	case "normal":
		return PriorityNormal, nil
	case "low":
		return PriorityLow, nil
	default:
		return PriorityLow, fmt.Errorf("unknown priority %q", value)
	}
}

type InheritanceScope int8

const (
	ScopeOff InheritanceScope = iota
	ScopeBackground
	ScopeAll
)

func (s InheritanceScope) String() string {
	switch s {
	case ScopeOff:
		return "off"
	case ScopeBackground:
		return "background"
	case ScopeAll:
		return "all"
	default:
		return "unknown"
	}
}

func ParseScope(value string) (InheritanceScope, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "off":
		return ScopeOff, nil
	case "background", "low":
		return ScopeBackground, nil
	case "all":
		return ScopeAll, nil
	default:
		return ScopeOff, fmt.Errorf("unknown inheritance scope %q", value)
	}
}

type Step struct {
	Name    string
	Lock    string
	Release bool
	Work    time.Duration
}

type JobSpec struct {
	ID       string
	Priority Priority
	Steps    []Step
}

type Config struct {
	Workers             int
	LowPriorityDeadline time.Duration
	LatencyWindow       int
}

func (c Config) normalized() Config {
	if c.Workers <= 0 {
		c.Workers = MaxWorkers
	}
	if c.Workers > MaxWorkers {
		c.Workers = MaxWorkers
	}
	if c.LowPriorityDeadline <= 0 {
		c.LowPriorityDeadline = 7 * time.Second
	}
	if c.LatencyWindow <= 0 {
		c.LatencyWindow = 4096
	}
	return c
}

func ValidateJob(spec JobSpec) error {
	if strings.TrimSpace(spec.ID) == "" {
		return errors.New("job id is required")
	}
	if spec.Priority < PriorityHigh || spec.Priority > PriorityLow {
		return fmt.Errorf("invalid priority %d", spec.Priority)
	}
	if len(spec.Steps) == 0 {
		return errors.New("job must contain at least one step")
	}

	held := ""
	for i, step := range spec.Steps {
		if step.Work < 0 {
			return fmt.Errorf("step %d has negative work duration", i)
		}
		if step.Lock != "" {
			if held != "" && held != step.Lock {
				return fmt.Errorf("step %d acquires %q while holding %q", i, step.Lock, held)
			}
			held = step.Lock
		}
		if step.Release {
			if held == "" {
				return fmt.Errorf("step %d releases a lock it does not hold", i)
			}
			held = ""
		}
	}
	if held != "" {
		return fmt.Errorf("job exits while holding lock %q", held)
	}
	return nil
}
