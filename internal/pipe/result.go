package pipe

import "time"

// Tier classifies a downstream receiver. Low-tier receivers may be paused
// by the operator and are the first to lose quota under pressure.
type Tier int

const (
	TierHigh Tier = iota
	TierLow
)

// Result is a single batch output record destined for exactly one receiver.
type Result struct {
	ID         uint64 // globally unique, assigned by the producer
	Receiver   string // routing key, selects the sink
	Seq        uint64 // per-receiver sequence, assigned by the router
	Payload    []byte
	EnqueuedAt time.Time
}

// Receiver is a downstream destination. Write must be idempotent-safe:
// the pipeline guarantees at-most-once invocation per Result.
type Receiver interface {
	Write(r *Result) error
}
