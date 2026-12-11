package retention

// Reason is the single authoritative explanation for a retention decision.
type Reason uint8

const (
	ReasonUnknown Reason = 0
	// ReasonLegalHold keeps the message because a legal hold is attached.
	ReasonLegalHold Reason = 1
	// ReasonProtectedTenant keeps the message because the tenant is exempt.
	ReasonProtectedTenant Reason = 2
	// ReasonWithinRetention keeps the message because its TTL has not lapsed.
	ReasonWithinRetention Reason = 3
	// ReasonTTLExpired deletes the message because its TTL lapsed.
	ReasonTTLExpired Reason = 4
)

func (r Reason) String() string {
	switch r {
	case ReasonLegalHold:
		return "legal_hold"
	case ReasonProtectedTenant:
		return "protected_tenant"
	case ReasonWithinRetention:
		return "within_retention"
	case ReasonTTLExpired:
		return "ttl_expired"
	default:
		return "unknown"
	}
}

// Window is the half-open sequence interval [StartSequence, EndSequence)
// covered by one retention run, pinned to a single evaluation watermark.
type Window struct {
	ID                string `json:"id"`
	StartSequence     int64  `json:"start_sequence"`
	EndSequence       int64  `json:"end_sequence"`
	WatermarkUnixNano int64  `json:"watermark_unix_nano"`
}

// Count returns the number of messages in the window.
func (w Window) Count() int64 {
	return w.EndSequence - w.StartSequence
}

// Message is the minimal projection of an online message needed to evaluate
// retention. The online stream is never mutated by a shadow run.
type Message struct {
	Sequence          int64
	TenantID          uint32
	TimestampUnixNano int64
	LegalHold         bool
}

// Decision is the policy outcome for exactly one message.
type Decision struct {
	Sequence int64
	Reason   Reason
}

// Delete reports whether the decision removes the message. Only an expired
// TTL with no overriding protection produces a deletion.
func (d Decision) Delete() bool {
	return d.Reason == ReasonTTLExpired
}
