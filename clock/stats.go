package clock

import "time"

// Stats is a point-in-time snapshot of scheduler activity.
type Stats struct {
	Mode Mode `json:"mode"`

	Pending    int    `json:"pending"`
	Scheduled  uint64 `json:"scheduled"`
	Dispatched uint64 `json:"dispatched"`
	Cancelled  uint64 `json:"cancelled"`

	BatchScheduled         uint64        `json:"batch_scheduled"`
	InteractiveScheduled   uint64        `json:"interactive_scheduled"`
	BatchDispatched        uint64        `json:"batch_dispatched"`
	InteractiveDispatched  uint64        `json:"interactive_dispatched"`
	InteractiveMissed      uint64        `json:"interactive_missed"`
	BatchMissed            uint64        `json:"batch_missed"`
	MaxInteractiveLateness time.Duration `json:"max_interactive_lateness_ns"`
	MaxBatchLateness       time.Duration `json:"max_batch_lateness_ns"`

	TimerWakeups           uint64        `json:"timer_wakeups"`
	ModeSwitches           uint64        `json:"mode_switches"`
	CallbackPanics         uint64        `json:"callback_panics"`
	InteractiveDeadlineSLO time.Duration `json:"interactive_slo_ns"`
	BatchDeadlineSLO       time.Duration `json:"batch_slo_ns"`
}

// WakeupsPerTimer returns the average number of wakeups handled for each timer
// activation. A larger number means better coalescing.
func (s Stats) WakeupsPerTimer() float64 {
	if s.TimerWakeups == 0 {
		return 0
	}
	return float64(s.Dispatched) / float64(s.TimerWakeups)
}
