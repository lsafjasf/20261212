// Package frame defines the length-prefixed binary frame protocol shared by
// every connection. All multi-byte integers are big-endian.
//
// Wire layout (8-byte header followed by payload):
//
//	offset 0: uint16 magic  (0x4E44, "ND")
//	offset 2: uint8  flags
//	offset 3: uint8  priority (0 = high/small, 1 = low/bulk)
//	offset 4: uint32 payload length
//
// Flag bits:
//
//	0x01 FrameEOF      last frame of a logical message
//	0x02 FrameChecksum payload ends with a trailing CRC32 (IEEE) of itself
//
// A truncated header or payload always returns ErrTruncated so callers never
// silently process a partial frame.
package frame

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
)

const (
	Magic      uint16 = 0x4E44
	HeaderSize        = 8
	// MaxPayload bounds the on-wire length, including the 4-byte checksum
	// trailer; logical payloads may span multiple frames.
	MaxPayload = (4 << 20) + 4
	// MaxLogicalPayload is the largest payload before CRC framing.
	MaxLogicalPayload = 4 << 20
	// ChunkSize is the default payload chunk used for multi-frame streaming,
	// matching the largest adaptive-tier buffer class.
	ChunkSize = 256 << 10

	FlagEOF      uint8 = 0x01
	FlagChecksum uint8 = 0x02
	FlagError    uint8 = 0x04

	PriorityHigh uint8 = 0
	PriorityLow  uint8 = 1
)

var (
	ErrBadMagic    = errors.New("frame: bad magic")
	ErrTruncated   = errors.New("frame: truncated frame")
	ErrTooLarge    = errors.New("frame: payload exceeds MaxPayload")
	ErrBadChecksum = errors.New("frame: checksum mismatch")
)

// Header is the decoded fixed-size frame header.
type Header struct {
	Flags    uint8
	Priority uint8
	Length   uint32
}

func (h Header) EOF() bool      { return h.Flags&FlagEOF != 0 }
func (h Header) Checksum() bool { return h.Flags&FlagChecksum != 0 }

// AppendHeader writes an 8-byte header into dst and returns the extended slice.
func AppendHeader(dst []byte, flags, priority uint8, length uint32) []byte {
	dst = binary.BigEndian.AppendUint16(dst, Magic)
	dst = append(dst, flags, priority)
	dst = binary.BigEndian.AppendUint32(dst, length)
	return dst
}

// ReadHeader reads exactly one header, distinguishing clean EOF from truncation.
func ReadHeader(r io.Reader) (Header, error) {
	var buf [HeaderSize]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return Header{}, io.EOF
		}
		return Header{}, ErrTruncated
	}
	if binary.BigEndian.Uint16(buf[0:2]) != Magic {
		return Header{}, ErrBadMagic
	}
	h := Header{
		Flags:    buf[2],
		Priority: buf[3],
		Length:   binary.BigEndian.Uint32(buf[4:8]),
	}
	if h.Length > MaxPayload {
		return h, ErrTooLarge
	}
	return h, nil
}

// ReadPayload reads exactly h.Length bytes into dst (grown as needed) and, when
// the checksum flag is set, verifies the trailing CRC32. The returned slice is
// the payload with the checksum stripped.
func ReadPayload(r io.Reader, h Header, dst []byte) ([]byte, error) {
	need := int(h.Length)
	if cap(dst) < need {
		dst = make([]byte, 0, need)
	}
	payload := dst[:need]
	if _, err := io.ReadFull(r, payload); err != nil {
		return nil, ErrTruncated
	}
	if h.Checksum() {
		if need < 4 {
			return nil, ErrBadChecksum
		}
		body := payload[:need-4]
		want := binary.BigEndian.Uint32(payload[need-4:])
		if crc32.ChecksumIEEE(body) != want {
			return nil, ErrBadChecksum
		}
		payload = body
	}
	return payload, nil
}

// EncodeFrame assembles a full frame (header + optional CRC + payload) into dst.
func EncodeFrame(dst []byte, flags, priority uint8, payload []byte) []byte {
	body := payload
	if flags&FlagChecksum != 0 {
		dst = AppendHeader(dst, flags, priority, uint32(len(payload)+4))
		dst = append(dst, payload...)
		dst = binary.BigEndian.AppendUint32(dst, crc32.ChecksumIEEE(payload))
		return dst
	}
	dst = AppendHeader(dst, flags, priority, uint32(len(body)))
	dst = append(dst, body...)
	return dst
}
