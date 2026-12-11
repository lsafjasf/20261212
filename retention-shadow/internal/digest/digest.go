package digest

import (
	"crypto/sha256"
	"encoding/hex"
	"hash"
)

// Hasher is a streaming SHA-256 accumulator. It never buffers the whole
// stream, so digesting a billion messages keeps constant memory.
type Hasher struct {
	h hash.Hash
}

func New() *Hasher {
	return &Hasher{h: sha256.New()}
}

func (d *Hasher) Write(p []byte) {
	d.h.Write(p)
}

// Hex returns the full lowercase hex digest and resets the hasher so the
// same instance can be reused for a fresh stream.
func (d *Hasher) Hex() string {
	sum := d.h.Sum(nil)
	d.h.Reset()
	return hex.EncodeToString(sum)
}

// Of returns the SHA-256 hex digest of a single byte slice.
func Of(p []byte) string {
	sum := sha256.Sum256(p)
	return hex.EncodeToString(sum[:])
}
