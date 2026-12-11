package tmib

import (
	"encoding/binary"
	"errors"
)

// TMIB (triangle mesh index buffer) binary layout.
//
// Header (32 bytes, little endian):
//
//	[0:4]   magic "TMIB"
//	[4:6]   version, currently 1
//	[6]     header size in bytes, currently 32
//	[7]     reserved, must be zero
//	[8]     topology: 0 = list, 1 = strip
//	[9]     restart enabled: 0/1
//	[10]    index width in bytes: 1, 2 or 4
//	[11]    validation flags: bit0 restart, bit1 width, bit2 boundary (7 = joint)
//	[12:16] reserved, must be zero
//	[16:20] vertex count (exclusive upper bound for indices)
//	[20:24] element count (number of index elements that follow)
//	[24:28] restart marker, stored as uint32 (zero disables restart)
//	[28:32] reserved, must be zero
//
// The body holds element_count fixed-width elements. For 1/2-byte widths the
// uint32 restart marker is truncated to the element width; its canonical value
// is the all-ones bit pattern of that width.
const (
	Magic         = "TMIB"
	HeaderSize    = 32
	Version       = uint16(1)
	TopologyList  = uint8(0)
	TopologyStrip = uint8(1)

	FlagRestart  = uint8(1 << 0) // strip restart marker validation
	FlagWidth    = uint8(1 << 1) // index width / marker width validation
	FlagBoundary = uint8(1 << 2) // boundary element validation
	FlagJoint    = FlagRestart | FlagWidth | FlagBoundary
)

var (
	ErrTruncated     = errors.New("tmib: truncated buffer")
	ErrBadMagic      = errors.New("tmib: bad magic")
	ErrBadVersion    = errors.New("tmib: unsupported version")
	ErrBadHeaderSize = errors.New("tmib: unsupported header size")
	ErrBadTopology   = errors.New("tmib: unknown topology")
	ErrBadWidth      = errors.New("tmib: index width must be 1, 2 or 4 bytes")
	ErrBadFlags      = errors.New("tmib: unknown validation flag bits")
	ErrReservedBytes = errors.New("tmib: reserved header bytes are non-zero")
	ErrBodyTruncated = errors.New("tmib: body shorter than declared element count")
	ErrBadMarker     = errors.New("tmib: restart marker does not fit index width")
)

// Header is the decoded TMIB header.
type Header struct {
	Version        uint16
	Topology       uint8
	RestartEnabled bool
	IndexWidth     uint8
	Flags          uint8
	VertexCount    uint32
	ElementCount   uint32
	Restart        uint32
}

// RestartValue returns the on-the-wire restart marker for the index width and
// whether restart is enabled for this buffer.
func (h Header) RestartValue() (value uint32, enabled bool) {
	if h.Restart == 0 || !h.RestartEnabled {
		return 0, false
	}
	switch h.IndexWidth {
	case 1:
		return h.Restart & 0xff, true
	case 2:
		return h.Restart & 0xffff, true
	default:
		return h.Restart, true
	}
}

func markerFitsWidth(marker uint32, width uint8) bool {
	switch width {
	case 1:
		return marker <= 0xff
	case 2:
		return marker <= 0xffff
	case 4:
		return true
	default:
		return false
	}
}

// ParseHeader decodes and structurally validates a TMIB header.
func ParseHeader(buf []byte) (Header, error) {
	if len(buf) < HeaderSize {
		return Header{}, ErrTruncated
	}
	if string(buf[0:4]) != Magic {
		return Header{}, ErrBadMagic
	}
	if buf[6] != HeaderSize {
		return Header{}, ErrBadHeaderSize
	}
	if buf[7] != 0 {
		return Header{}, ErrReservedBytes
	}
	h := Header{
		Version:        binary.LittleEndian.Uint16(buf[4:6]),
		Topology:       buf[8],
		RestartEnabled: buf[9] != 0,
		IndexWidth:     buf[10],
		Flags:          buf[11],
		VertexCount:    binary.LittleEndian.Uint32(buf[16:20]),
		ElementCount:   binary.LittleEndian.Uint32(buf[20:24]),
		Restart:        binary.LittleEndian.Uint32(buf[24:28]),
	}
	if h.Version != Version {
		return h, ErrBadVersion
	}
	if h.Topology != TopologyList && h.Topology != TopologyStrip {
		return h, ErrBadTopology
	}
	if h.IndexWidth != 1 && h.IndexWidth != 2 && h.IndexWidth != 4 {
		return h, ErrBadWidth
	}
	if h.Flags&^FlagJoint != 0 {
		return h, ErrBadFlags
	}
	if binary.LittleEndian.Uint32(buf[12:16]) != 0 ||
		binary.LittleEndian.Uint32(buf[28:32]) != 0 {
		return h, ErrReservedBytes
	}
	if h.Restart != 0 && !markerFitsWidth(h.Restart, h.IndexWidth) {
		return h, ErrBadMarker
	}
	need := int64(h.ElementCount) * int64(h.IndexWidth)
	if int64(len(buf)-HeaderSize) < need {
		return h, ErrBodyTruncated
	}
	return h, nil
}

// readElement decodes one fixed-width index element at byte offset off.
func readElement(buf []byte, off uint64, width uint8) uint32 {
	switch width {
	case 1:
		return uint32(buf[off])
	case 2:
		return uint32(binary.LittleEndian.Uint16(buf[off:]))
	default:
		return binary.LittleEndian.Uint32(buf[off:])
	}
}

// DecodeElement decodes one fixed-width index element at byte offset off.
// It is exported for independent oracle decoders in test tooling.
func DecodeElement(buf []byte, off uint64, width uint8) uint32 {
	return readElement(buf, off, width)
}
