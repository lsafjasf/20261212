package clock

import "time"

// Mode selects the wakeup quantization policy used by the scheduler.
type Mode string

const (
	// ModeCoarse coalesces batch wakeups into coarse batches. Interactive
	// wakeups remain on the precise lane.
	ModeCoarse Mode = "coarse"
	// ModePrecise applies the precise bucket to every priority.
	ModePrecise Mode = "precise"
)

// Valid reports whether m is a supported mode.
func (m Mode) Valid() bool {
	return m == ModeCoarse || m == ModePrecise
}

// Priority determines which deadline budget applies to a wakeup.
type Priority string

const (
	// PriorityBatch is background work that may absorb up to the batch SLO.
	PriorityBatch Priority = "batch"
	// PriorityInteractive is latency-sensitive work near a deadline.
	PriorityInteractive Priority = "interactive"
)

// Valid reports whether p is a supported priority.
func (p Priority) Valid() bool {
	return p == PriorityBatch || p == PriorityInteractive
}

// Request describes one wakeup. Callback runs on the scheduler loop and must
// return quickly; it must not call blocking scheduler methods.
type Request struct {
	Deadline time.Time `json:"deadline"`
	Priority Priority  `json:"priority"`
	Callback Callback  `json:"-"`
}

// Callback receives the dispatch details for a wakeup.
type Callback func(Event)

// Event is passed to a wakeup callback.
type Event struct {
	ID         uint64
	Deadline   time.Time
	Dispatched time.Time
	Priority   Priority
	Mode       Mode
	Lateness   time.Duration
}
