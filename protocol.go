package tailreplica

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

const (
	FrameMagic      = "TLR1"
	FrameVersion    = 1
	FrameHeaderSize = 44
)

type FrameType uint8

const (
	FrameBegin  FrameType = 1
	FrameData   FrameType = 2
	FrameCommit FrameType = 3
)

func (t FrameType) String() string {
	switch t {
	case FrameBegin:
		return "BEGIN"
	case FrameData:
		return "DATA"
	case FrameCommit:
		return "COMMIT"
	default:
		return fmt.Sprintf("FRAME(%d)", uint8(t))
	}
}

// FrameHeader is the fixed-width prefix of every WAL frame. CommitUnixNano is
// populated only for COMMIT frames and is excluded from transaction identity.
type FrameHeader struct {
	Version        uint8
	Type           FrameType
	Flags          uint8
	LSN            uint64
	TxnID          uint64
	RecordIndex    uint32
	PayloadLength  uint32
	CommitUnixNano int64
	CRC32          uint32
}

func (h FrameHeader) FrameSize() int64 {
	return int64(FrameHeaderSize) + int64(h.PayloadLength)
}

var crcTable = crc32.MakeTable(crc32.IEEE)

func encodeFrame(dst []byte, h FrameHeader, payload []byte) ([]byte, error) {
	if h.Version == 0 {
		h.Version = FrameVersion
	}
	if uint32(len(payload)) != h.PayloadLength {
		return nil, fmt.Errorf("payload length mismatch: header=%d actual=%d", h.PayloadLength, len(payload))
	}
	need := FrameHeaderSize + len(payload)
	if cap(dst) < need {
		dst = make([]byte, need)
	}
	dst = dst[:need]
	copy(dst[:4], FrameMagic)
	dst[4] = h.Version
	dst[5] = byte(h.Type)
	dst[6] = h.Flags
	dst[7] = FrameHeaderSize
	binary.LittleEndian.PutUint64(dst[8:16], h.LSN)
	binary.LittleEndian.PutUint64(dst[16:24], h.TxnID)
	binary.LittleEndian.PutUint32(dst[24:28], h.RecordIndex)
	binary.LittleEndian.PutUint32(dst[28:32], h.PayloadLength)
	binary.LittleEndian.PutUint64(dst[32:40], uint64(h.CommitUnixNano))
	copy(dst[FrameHeaderSize:], payload)
	checksum := crc32.Update(0, crcTable, dst[:40])
	checksum = crc32.Update(checksum, crcTable, payload)
	binary.LittleEndian.PutUint32(dst[40:44], checksum)
	return dst, nil
}

func decodeHeader(buf []byte) (FrameHeader, error) {
	var h FrameHeader
	if len(buf) < FrameHeaderSize {
		return h, ErrShortFrame
	}
	if string(buf[:4]) != FrameMagic {
		return h, fmt.Errorf("%w: bad magic %q", ErrCorruptFrame, buf[:4])
	}
	if buf[4] != FrameVersion {
		return h, fmt.Errorf("%w: unknown version %d", ErrCorruptFrame, buf[4])
	}
	if int(buf[7]) != FrameHeaderSize {
		return h, fmt.Errorf("%w: bad header size %d", ErrCorruptFrame, buf[7])
	}
	h.Version = buf[4]
	h.Type = FrameType(buf[5])
	h.Flags = buf[6]
	h.LSN = binary.LittleEndian.Uint64(buf[8:16])
	h.TxnID = binary.LittleEndian.Uint64(buf[16:24])
	h.RecordIndex = binary.LittleEndian.Uint32(buf[24:28])
	h.PayloadLength = binary.LittleEndian.Uint32(buf[28:32])
	h.CommitUnixNano = int64(binary.LittleEndian.Uint64(buf[32:40]))
	h.CRC32 = binary.LittleEndian.Uint32(buf[40:44])
	switch h.Type {
	case FrameBegin, FrameData, FrameCommit:
	default:
		return h, fmt.Errorf("%w: unknown frame type %d", ErrCorruptFrame, h.Type)
	}
	return h, nil
}

func verifyPayload(h FrameHeader, header []byte, payload []byte) error {
	checksum := crc32.Update(0, crcTable, header[:40])
	checksum = crc32.Update(checksum, crcTable, payload)
	if checksum != h.CRC32 {
		return fmt.Errorf("%w: %s lsn=%d crc=%08x want=%08x", ErrCorruptFrame, h.Type, h.LSN, h.CRC32, checksum)
	}
	return nil
}
