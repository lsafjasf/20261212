package storage

// Pattern fills and verifies deterministic volume content without keeping a
// golden byte copy in memory. The byte at an offset is a stable function of
// the volume seed and that offset.
func Pattern(seed, offset int64, b []byte) {
	for i := range b {
		position := offset + int64(i)
		value := uint64(seed) ^ uint64(position)*0x9E3779B97F4A7C15
		value ^= value >> 29
		b[i] = byte(value)
	}
}

// Verify reports whether b matches Pattern at the given offset.
func Verify(seed, offset int64, b []byte) bool {
	expected := make([]byte, len(b))
	Pattern(seed, offset, expected)
	for i := range b {
		if b[i] != expected[i] {
			return false
		}
	}
	return true
}
