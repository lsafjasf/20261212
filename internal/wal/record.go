package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
)

const (
	magic32           uint32 = 0x57414C31 // "WAL1"
	version1          uint16 = 1
	frameHeaderSize          = 28
	crcSize                  = 4
	maxPayloadSize           = 64 << 20
	defaultCopyBuffer        = 32 << 10
)

var (
	// ErrPartialFrame means a frame ended before its declared bytes arrived.
	ErrPartialFrame = errors.New("wal: partial frame")
	// ErrChecksum means a frame CRC does not match its bytes.
	ErrChecksum = errors.New("wal: frame checksum mismatch")
	// ErrFrameTooLarge means a declared payload exceeds the safety limit.
	ErrFrameTooLarge = errors.New("wal: frame payload too large")
)

// Record is one durable WAL record. Seq is globally contiguous in segment
// order and SegmentID identifies the file that contains the frame.
type Record struct {
	SegmentID uint64
	Seq       uint64
	Payload   []byte
}

// encodeFrame appends one framed record to dst. The on-disk layout is:
// magic(4) version(2) flags(2) segment_id(8) seq(8) payload_len(4)
// payload(n) crc32(4), where CRC covers every preceding byte.
func encodeFrame(dst []byte, rec Record) ([]byte, error) {
	if len(rec.Payload) > maxPayloadSize {
		return nil, fmt.Errorf("%w: %d bytes", ErrFrameTooLarge, len(rec.Payload))
	}
	frame := make([]byte, 0, frameHeaderSize+len(rec.Payload)+crcSize)
	header := make([]byte, frameHeaderSize)
	binary.BigEndian.PutUint32(header[0:4], magic32)
	binary.BigEndian.PutUint16(header[4:6], version1)
	binary.BigEndian.PutUint16(header[6:8], 0)
	binary.BigEndian.PutUint64(header[8:16], rec.SegmentID)
	binary.BigEndian.PutUint64(header[16:24], rec.Seq)
	binary.BigEndian.PutUint32(header[24:28], uint32(len(rec.Payload)))
	frame = append(frame, header...)
	frame = append(frame, rec.Payload...)
	checksum := crc32.NewIEEE()
	checksum.Write(header)
	checksum.Write(rec.Payload)
	var crcBytes [crcSize]byte
	binary.BigEndian.PutUint32(crcBytes[:], checksum.Sum32())
	frame = append(frame, crcBytes[:]...)
	return append(dst, frame...), nil
}

// ReadFrame reads exactly one frame and returns the number of bytes consumed.
// A clean EOF before the header is returned as io.EOF. A truncated frame is
// wrapped with ErrPartialFrame so recovery can trim only the tail.
func ReadFrame(r io.Reader) (Record, int, error) {
	header := make([]byte, frameHeaderSize)
	headerBytes, err := io.ReadFull(r, header)
	if err != nil {
		if errors.Is(err, io.EOF) && headerBytes == 0 {
			return Record{}, 0, io.EOF
		}
		return Record{}, headerBytes, fmt.Errorf("%w: header: %v", ErrPartialFrame, err)
	}

	magic := binary.BigEndian.Uint32(header[0:4])
	if magic != magic32 {
		return Record{}, headerBytes, fmt.Errorf("wal: bad magic %#x", magic)
	}
	version := binary.BigEndian.Uint16(header[4:6])
	if version != version1 {
		return Record{}, headerBytes, fmt.Errorf("wal: unsupported version %d", version)
	}
	payloadLen := binary.BigEndian.Uint32(header[24:28])
	if payloadLen > maxPayloadSize {
		return Record{}, headerBytes, fmt.Errorf("%w: %d", ErrFrameTooLarge, payloadLen)
	}

	payload := make([]byte, payloadLen)
	payloadBytes, err := io.ReadFull(r, payload)
	consumed := headerBytes + payloadBytes
	if err != nil {
		return Record{}, consumed, fmt.Errorf("%w: payload: %v", ErrPartialFrame, err)
	}

	crcBytes := make([]byte, crcSize)
	crcRead, err := io.ReadFull(r, crcBytes)
	consumed += crcRead
	if err != nil {
		return Record{}, consumed, fmt.Errorf("%w: crc: %v", ErrPartialFrame, err)
	}

	checksum := crc32.NewIEEE()
	checksum.Write(header)
	checksum.Write(payload)
	if got := binary.BigEndian.Uint32(crcBytes); got != checksum.Sum32() {
		return Record{}, consumed, fmt.Errorf("%w: segment=%d seq=%d", ErrChecksum,
			binary.BigEndian.Uint64(header[8:16]), binary.BigEndian.Uint64(header[16:24]))
	}

	return Record{
		SegmentID: binary.BigEndian.Uint64(header[8:16]),
		Seq:       binary.BigEndian.Uint64(header[16:24]),
		Payload:   payload,
	}, consumed, nil
}

// ScanResult contains complete frames and the byte offset immediately after
// the last valid frame. PartialTail is true when the final frame was cut off.
type ScanResult struct {
	Records     []Record
	ValidEnd    int64
	PartialTail bool
}

// ScanFrames decodes all complete frames in r. A truncated final frame is not
// an error; the caller can truncate the file to ValidEnd during recovery.
func ScanFrames(r io.Reader) (ScanResult, error) {
	result := ScanResult{}
	var offset int64
	for {
		rec, consumed, err := ReadFrame(r)
		offset += int64(consumed)
		if errors.Is(err, io.EOF) {
			result.ValidEnd = offset
			return result, nil
		}
		if err != nil {
			if errors.Is(err, ErrPartialFrame) {
				result.PartialTail = true
				return result, nil
			}
			return result, err
		}
		result.Records = append(result.Records, rec)
		result.ValidEnd = offset
	}
}
