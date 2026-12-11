package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	// Magic is the stable WAL block marker.
	Magic = "WALBLOCK"

	// MagicSize is the number of bytes occupied by Magic.
	MagicSize = 8

	// HeaderSize is the packed fixed header size.
	HeaderSize = 38

	// CRCSize is the trailing frame checksum size.
	CRCSize = 4

	// Overhead is the fixed per-block space added outside the payload.
	Overhead = HeaderSize + CRCSize

	// FormatV1 is the legacy on-disk frame format using CRC-32/IEEE.
	FormatV1 byte = 1

	// FormatV2 is the current frame format using CRC-32/Castagnoli.
	FormatV2 byte = 2

	// RecordV1 and RecordV2 are logical transaction schema versions.
	RecordV1 byte = 1
	RecordV2 byte = 2

	// FlagCommitted marks a complete committed transaction block.
	FlagCommitted byte = 1 << 0

	// MaxPayloadSize prevents a corrupted length from causing an oversized allocation.
	MaxPayloadSize = 1 << 30
)

var (
	// ErrInvalidFrame means a block does not contain a recognizable frame.
	ErrInvalidFrame = errors.New("wal: invalid frame")
	// ErrUnsupportedFormat means the frame version is unknown.
	ErrUnsupportedFormat = errors.New("wal: unsupported frame format")
	// ErrLengthMismatch means a local replacement does not fit the old span.
	ErrLengthMismatch = errors.New("wal: replacement length does not match block span")
)

var (
	crcIEEE       = crc32.MakeTable(crc32.IEEE)
	crcCastagnoli = crc32.MakeTable(crc32.Castagnoli)
)

// Header is the packed metadata preceding a block payload.
type Header struct {
	FormatVersion byte
	RecordVersion byte
	Flags         byte
	Epoch         uint16
	LSN           uint64
	BatchID       uint64
	Sequence      uint32
	DataLength    uint32
}

// Encode writes the packed header into dst. dst must have at least HeaderSize bytes.
func (h Header) Encode(dst []byte) {
	copy(dst[0:MagicSize], Magic)
	dst[8] = h.FormatVersion
	dst[9] = h.RecordVersion
	dst[10] = h.Flags
	dst[11] = 0
	binary.LittleEndian.PutUint16(dst[12:14], h.Epoch)
	binary.LittleEndian.PutUint64(dst[14:22], h.LSN)
	binary.LittleEndian.PutUint64(dst[22:30], h.BatchID)
	binary.LittleEndian.PutUint32(dst[30:34], h.Sequence)
	binary.LittleEndian.PutUint32(dst[34:38], h.DataLength)
}

// DecodeHeader parses a packed header and validates its magic and length bound.
func DecodeHeader(b []byte) (Header, error) {
	var h Header
	if len(b) < HeaderSize {
		return h, fmt.Errorf("%w: short header %d bytes", ErrInvalidFrame, len(b))
	}
	if string(b[0:MagicSize]) != Magic {
		return h, fmt.Errorf("%w: bad magic %q", ErrInvalidFrame, b[0:MagicSize])
	}
	h.FormatVersion = b[8]
	h.RecordVersion = b[9]
	h.Flags = b[10]
	h.Epoch = binary.LittleEndian.Uint16(b[12:14])
	h.LSN = binary.LittleEndian.Uint64(b[14:22])
	h.BatchID = binary.LittleEndian.Uint64(b[22:30])
	h.Sequence = binary.LittleEndian.Uint32(b[30:34])
	h.DataLength = binary.LittleEndian.Uint32(b[34:38])
	if h.DataLength > MaxPayloadSize {
		return h, fmt.Errorf("%w: payload length %d exceeds limit", ErrInvalidFrame, h.DataLength)
	}
	return h, nil
}

// Checksum returns the CRC-32/IEEE checksum for header-plus-payload bytes.
func Checksum(formatVersion byte, data []byte) (uint32, error) {
	switch formatVersion {
	case FormatV1, FormatV2:
		return crc32.ChecksumIEEE(data), nil
	default:
		return 0, fmt.Errorf("%w: %d", ErrUnsupportedFormat, formatVersion)
	}
}

// FrameLength returns the complete encoded length for a header and payload length.
func FrameLength(dataLength int) int {
	return HeaderSize + dataLength + CRCSize
}

// EncodeFrame encodes one self-contained WAL block with its trailing checksum.
func EncodeFrame(h Header, payload []byte) ([]byte, error) {
	if len(payload) > MaxPayloadSize {
		return nil, fmt.Errorf("wal: payload %d exceeds limit", len(payload))
	}
	if h.FormatVersion != FormatV1 && h.FormatVersion != FormatV2 {
		return nil, fmt.Errorf("%w: %d", ErrUnsupportedFormat, h.FormatVersion)
	}
	h.DataLength = uint32(len(payload))
	total := FrameLength(len(payload))
	frame := make([]byte, total)
	h.Encode(frame)
	copy(frame[HeaderSize:HeaderSize+len(payload)], payload)
	checksum, err := Checksum(h.FormatVersion, frame[:HeaderSize+len(payload)])
	if err != nil {
		return nil, err
	}
	binary.LittleEndian.PutUint32(frame[total-CRCSize:], checksum)
	return frame, nil
}
