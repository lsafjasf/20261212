package storage

import "errors"

// BlockSize is the only alignment the accelerated read path supports.
const BlockSize = 1 << 12 // 4 KiB

// ErrUnsupportedAlignment is returned by the aligned fast path when a read
// touches an extent whose layout predates the 4 KiB block convention.
var ErrUnsupportedAlignment = errors.New("storage: unsupported alignment for fast path")

// Aligned reports whether the half-open range [off, off+length) starts and
// ends on a BlockSize boundary.
func Aligned(off, length int64) bool {
	return off >= 0 && length >= 0 && off%BlockSize == 0 && length%BlockSize == 0
}
