package synth

import "retention-shadow/internal/retention"

// Generator deterministically synthesizes the online message stream for a
// window. It holds no per-message state: message at sequence s is a pure
// function of s, so shadow, verify and apply always observe identical
// inputs and the resident memory stays flat regardless of window size.
type Generator struct {
	window          retention.Window
	ttlSeconds      int64
	ageSpanSeconds  uint64
	legalHoldPeriod int64
}

const knuthMultiplier uint64 = 2654435761

// NewGenerator builds a generator for the given window and policy TTL. The
// synthetic age spans three TTLs, so about two thirds of messages are past
// expiry before tenant and legal-hold protections are applied.
func NewGenerator(window retention.Window, ttlSeconds int64) *Generator {
	return &Generator{
		window:          window,
		ttlSeconds:      ttlSeconds,
		ageSpanSeconds:  uint64(3 * ttlSeconds),
		legalHoldPeriod: 83333,
	}
}

// Message returns the deterministic message at a sequence. The same call at
// the same sequence always returns the same value in every run mode.
func (g *Generator) Message(sequence int64) retention.Message {
	h := uint64(sequence) * knuthMultiplier
	tenantID := uint32((h >> 32) % 100000)
	ageSeconds := int64(h % g.ageSpanSeconds)
	return retention.Message{
		Sequence:          sequence,
		TenantID:          tenantID,
		TimestampUnixNano: g.window.WatermarkUnixNano - ageSeconds*1_000_000_000,
		LegalHold:         sequence%g.legalHoldPeriod == 7,
	}
}

// Stream invokes fn for every message in the window in sequence order. It
// allocates no buffer and stops early if fn returns false.
func (g *Generator) Stream(fn func(retention.Message) bool) {
	for seq := g.window.StartSequence; seq < g.window.EndSequence; seq++ {
		if !fn(g.Message(seq)) {
			return
		}
	}
}

// StreamE is like Stream but returns nil on a full pass. It exists so callers
// can distinguish an early stop requested inside fn from a completed window.
func (g *Generator) StreamE(fn func(retention.Message) bool) error {
	for seq := g.window.StartSequence; seq < g.window.EndSequence; seq++ {
		if !fn(g.Message(seq)) {
			return nil
		}
	}
	return nil
}
