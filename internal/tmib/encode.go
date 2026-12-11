package tmib

import (
	"encoding/binary"
)

// EncodeOptions controls header generation.
type EncodeOptions struct {
	Topology       uint8
	RestartEnabled bool
	IndexWidth     uint8
	Flags          uint8
	VertexCount    uint32
	Restart        uint32
}

// DefaultRestart returns the canonical all-ones restart marker for a width.
func DefaultRestart(width uint8) uint32 {
	switch width {
	case 1:
		return 0xff
	case 2:
		return 0xffff
	default:
		return 0xffffffff
	}
}

// Encode builds a complete TMIB buffer from logical uint32 elements, packing
// each one at the configured index width.
func Encode(opts EncodeOptions, elements []uint32) []byte {
	width := opts.IndexWidth
	body := make([]byte, len(elements)*int(width))
	for i, v := range elements {
		off := i * int(width)
		switch width {
		case 1:
			body[off] = byte(v)
		case 2:
			binary.LittleEndian.PutUint16(body[off:], uint16(v))
		default:
			binary.LittleEndian.PutUint32(body[off:], v)
		}
	}

	buf := make([]byte, HeaderSize+len(body))
	WriteHeader(buf, opts, uint32(len(elements)))
	copy(buf[HeaderSize:], body)
	return buf
}

// WriteHeader encodes a TMIB header into the first HeaderSize bytes of buf.
func WriteHeader(buf []byte, opts EncodeOptions, elementCount uint32) {
	copy(buf[0:4], Magic)
	binary.LittleEndian.PutUint16(buf[4:6], Version)
	buf[6] = HeaderSize
	buf[8] = opts.Topology
	if opts.RestartEnabled {
		buf[9] = 1
	}
	buf[10] = opts.IndexWidth
	buf[11] = opts.Flags
	binary.LittleEndian.PutUint32(buf[16:20], opts.VertexCount)
	binary.LittleEndian.PutUint32(buf[20:24], elementCount)
	binary.LittleEndian.PutUint32(buf[24:28], opts.Restart)
}
