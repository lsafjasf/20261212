package harness

import "fallbackread/internal/storage"

// volumeSeed mirrors storage.DefaultDeviceConfig so the harness can verify
// returned content without reaching into device internals.
const volumeSeed = int64(0x51A17)

// rng is a tiny deterministic xorshift generator for reproducible workloads.
type rng struct {
	state uint64
}

func newRng(seed uint64) *rng {
	if seed == 0 {
		seed = 1
	}
	return &rng{state: seed}
}

func (r *rng) next() uint64 {
	value := r.state
	value ^= value << 13
	value ^= value >> 7
	value ^= value << 17
	r.state = value
	return value
}

// offset returns a BlockSize-aligned read offset within [0, bound].
func (r *rng) offset(bound int64) int64 {
	if bound <= 0 {
		return 0
	}
	slots := bound / storage.BlockSize
	off := int64(r.next()%uint64(slots)) * storage.BlockSize
	return off
}
