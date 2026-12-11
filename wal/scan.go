package wal

import (
	"bytes"
	"encoding/binary"
	"io"
	"os"
)

// Block is one successfully validated WAL block.
type Block struct {
	Offset   int64
	Index    int
	Header   Header
	Payload  []byte
	Checksum uint32
}

// Corruption identifies one unreadable or invalid block without stopping scan.
type Corruption struct {
	Offset           int64
	Span             int
	Index            int
	LSN              uint64
	FormatVersion    byte
	RecordVersion    byte
	Reason           string
	ExpectedChecksum uint32
	ActualChecksum   uint32
}

// ScanResult contains healthy blocks, precise corruption coordinates and version counts.
type ScanResult struct {
	Blocks            []Block
	Corruptions       []Corruption
	FormatCounts      map[byte]int
	RecordCounts      map[byte]int
	ValidPayloadBytes int64
	Size              int64
}

// ScanBytes scans a complete WAL image and collects every valid block.
func ScanBytes(data []byte) *ScanResult {
	return scanFrames(data, nil)
}

// scanFrames scans one image. When onBlock is non-nil, valid blocks are delivered
// to the callback and are not retained in ScanResult.Blocks.
func scanFrames(data []byte, onBlock func(Block)) *ScanResult {
	result := &ScanResult{
		FormatCounts: make(map[byte]int),
		RecordCounts: make(map[byte]int),
		Size:         int64(len(data)),
	}

	frameIndex := 0
	for pos := 0; pos < len(data); {
		offset := int64(pos)
		if len(data)-pos < HeaderSize {
			result.Corruptions = append(result.Corruptions, Corruption{
				Offset: offset, Span: len(data) - pos, Index: frameIndex,
				Reason: "truncated-header",
			})
			break
		}

		header, err := DecodeHeader(data[pos:])
		if err != nil {
			next := resyncMagic(data, pos)
			span := next - pos
			if next < 0 {
				span = len(data) - pos
			}
			result.Corruptions = append(result.Corruptions, Corruption{
				Offset: offset, Span: span, Index: frameIndex, Reason: "bad-magic",
			})
			frameIndex++
			if next < 0 {
				break
			}
			pos = next
			continue
		}

		total := FrameLength(int(header.DataLength))
		if total > len(data)-pos {
			result.Corruptions = append(result.Corruptions, Corruption{
				Offset: offset, Span: len(data) - pos, Index: frameIndex,
				LSN: header.LSN, FormatVersion: header.FormatVersion,
				RecordVersion: header.RecordVersion, Reason: "truncated-frame",
			})
			break
		}

		bodyEnd := pos + HeaderSize + int(header.DataLength)
		frameEnd := pos + total
		payload := data[pos+HeaderSize : bodyEnd]
		storedChecksum := binary.LittleEndian.Uint32(data[frameEnd-CRCSize:])
		actualChecksum, checksumErr := Checksum(header.FormatVersion, data[pos:bodyEnd])
		if checksumErr != nil || actualChecksum != storedChecksum {
			reason := "checksum-mismatch"
			if checksumErr != nil {
				reason = "unsupported-format"
			}
			result.Corruptions = append(result.Corruptions, Corruption{
				Offset: offset, Span: total, Index: frameIndex,
				LSN: header.LSN, FormatVersion: header.FormatVersion,
				RecordVersion: header.RecordVersion, Reason: reason,
				ExpectedChecksum: storedChecksum, ActualChecksum: actualChecksum,
			})
			pos = frameEnd
			frameIndex++
			continue
		}

		block := Block{
			Offset: offset, Index: frameIndex, Header: header,
			Payload: payload, Checksum: storedChecksum,
		}
		if onBlock == nil {
			result.Blocks = append(result.Blocks, block)
		} else {
			onBlock(block)
		}
		result.FormatCounts[header.FormatVersion]++
		result.RecordCounts[header.RecordVersion]++
		result.ValidPayloadBytes += int64(header.DataLength)
		pos = frameEnd
		frameIndex++
	}

	return result
}

// ScanFile reads and scans a WAL file.
func ScanFile(path string) (*ScanResult, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return ScanBytes(data), nil
}

// ScanReaderAt scans a random-access WAL image by reading its full byte range.
func ScanReaderAt(r io.ReaderAt, size int64) (*ScanResult, error) {
	if size < 0 {
		return nil, ErrInvalidFrame
	}
	data := make([]byte, size)
	if _, err := r.ReadAt(data, 0); err != nil && err != io.EOF {
		return nil, err
	}
	return ScanBytes(data), nil
}

func resyncMagic(data []byte, pos int) int {
	needle := []byte(Magic)
	next := bytes.Index(data[pos+MagicSize:], needle)
	if next < 0 {
		return -1
	}
	return pos + MagicSize + next
}
