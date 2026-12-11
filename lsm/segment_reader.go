package lsm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"sort"
)

type segmentFooter struct {
	indexOffset int64
	indexCount  uint64
	indexCRC    uint32
	segmentID   uint64
	version     uint16
}

// SegmentReader validates and reads one immutable segment. ReadAt calls are
// safe for concurrent use because the underlying file handle is immutable.
type SegmentReader struct {
	path   string
	f      *os.File
	size   int64
	footer segmentFooter
	index  []IndexEntry
}

func readFullAt(f *os.File, buf []byte, offset int64) error {
	for len(buf) > 0 {
		n, err := f.ReadAt(buf, offset)
		if n > 0 {
			buf = buf[n:]
			offset += int64(n)
		}
		if err != nil {
			if errors.Is(err, io.EOF) && len(buf) == 0 {
				return nil
			}
			return err
		}
	}
	return nil
}

// OpenSegment opens and validates a segment against manifest metadata.
func OpenSegment(path string, meta SegmentMeta) (*SegmentReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	size := st.Size()
	if size < segmentHeaderSize+segmentFooterSize {
		_ = f.Close()
		return nil, ErrInvalidSegment
	}
	if meta.Size != 0 && meta.Size != size {
		_ = f.Close()
		return nil, ErrInvalidSegment
	}
	header := make([]byte, segmentHeaderSize)
	if err := readFullAt(f, header, 0); err != nil {
		_ = f.Close()
		return nil, err
	}
	if string(header[0:8]) != segmentMagic || binary.LittleEndian.Uint16(header[8:10]) != segmentFormatVersion {
		_ = f.Close()
		return nil, ErrInvalidSegment
	}
	headerID := binary.LittleEndian.Uint64(header[12:20])
	if meta.ID != 0 && headerID != meta.ID {
		_ = f.Close()
		return nil, ErrInvalidSegment
	}

	footerBytes := make([]byte, segmentFooterSize)
	if err := readFullAt(f, footerBytes, size-segmentFooterSize); err != nil {
		_ = f.Close()
		return nil, err
	}
	footer := segmentFooter{
		indexOffset: int64(binary.LittleEndian.Uint64(footerBytes[0:8])),
		indexCount:  binary.LittleEndian.Uint64(footerBytes[8:16]),
		indexCRC:    binary.LittleEndian.Uint32(footerBytes[16:20]),
		segmentID:   binary.LittleEndian.Uint64(footerBytes[20:28]),
		version:     binary.LittleEndian.Uint16(footerBytes[28:30]),
	}
	if string(footerBytes[30:38]) != segmentMagic || footer.version != segmentFormatVersion {
		_ = f.Close()
		return nil, ErrInvalidSegment
	}
	if footer.segmentID != headerID || (meta.ID != 0 && footer.segmentID != meta.ID) {
		_ = f.Close()
		return nil, ErrInvalidSegment
	}
	if footer.indexOffset < segmentHeaderSize || footer.indexOffset > size-segmentFooterSize {
		_ = f.Close()
		return nil, ErrInvalidSegment
	}
	indexLen := size - segmentFooterSize - footer.indexOffset
	if indexLen < 0 || uint64(indexLen) > 1<<30 {
		_ = f.Close()
		return nil, ErrInvalidSegment
	}
	indexBytes := make([]byte, indexLen)
	if err := readFullAt(f, indexBytes, footer.indexOffset); err != nil {
		_ = f.Close()
		return nil, err
	}
	if crc32.ChecksumIEEE(indexBytes) != footer.indexCRC {
		_ = f.Close()
		return nil, ErrInvalidSegment
	}
	index := make([]IndexEntry, 0, footer.indexCount)
	pos := 0
	for uint64(len(index)) < footer.indexCount {
		key, offset, next, err := decodeIndexEntry(indexBytes[pos:])
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		index = append(index, IndexEntry{Key: key, Offset: offset})
		pos += next
	}
	if pos != len(indexBytes) || len(index) == 0 {
		_ = f.Close()
		return nil, ErrInvalidSegment
	}
	return &SegmentReader{path: path, f: f, size: size, footer: footer, index: index}, nil
}

func (r *SegmentReader) Close() error {
	return r.f.Close()
}

func (r *SegmentReader) dataEnd() int64 { return r.footer.indexOffset }

func (r *SegmentReader) readRecordAt(offset int64) (Entry, int64, error) {
	if offset < segmentHeaderSize || offset >= r.dataEnd() {
		return Entry{}, offset, io.EOF
	}
	lenBuf := make([]byte, 4)
	if err := readFullAt(r.f, lenBuf, offset); err != nil {
		return Entry{}, offset, err
	}
	payloadLen := int(binary.LittleEndian.Uint32(lenBuf))
	if payloadLen <= 0 || uint32(payloadLen) > maxFramePayload {
		return Entry{}, offset, ErrInvalidSegment
	}
	next := offset + 4 + int64(payloadLen) + 4
	if next > r.dataEnd() {
		return Entry{}, offset, ErrInvalidSegment
	}
	frame := make([]byte, payloadLen+4)
	if err := readFullAt(r.f, frame, offset+4); err != nil {
		return Entry{}, offset, err
	}
	expectedCRC := binary.LittleEndian.Uint32(frame[payloadLen : payloadLen+4])
	if crc32.ChecksumIEEE(frame[:payloadLen]) != expectedCRC {
		return Entry{}, offset, ErrInvalidSegment
	}
	e, err := decodeRecordPayload(frame[:payloadLen])
	return e, next, err
}

// Get returns the exact key. Segment keys are unique in committed segments.
func (r *SegmentReader) Get(key []byte) (Entry, bool, error) {
	search := sort.Search(len(r.index), func(i int) bool {
		return bytes.Compare(r.index[i].Key, key) > 0
	})
	idx := search - 1
	if idx < 0 {
		return Entry{}, false, nil
	}
	offset := r.index[idx].Offset
	for offset < r.dataEnd() {
		e, next, err := r.readRecordAt(offset)
		if err == io.EOF {
			break
		}
		if err != nil {
			return Entry{}, false, err
		}
		cmp := bytes.Compare(e.Key, key)
		if cmp == 0 {
			return e, true, nil
		}
		if cmp > 0 {
			return Entry{}, false, nil
		}
		offset = next
	}
	return Entry{}, false, nil
}

// SegmentIterator sequentially scans all records.
type SegmentIterator struct {
	r      *SegmentReader
	offset int64
}

func (r *SegmentReader) Iterator() *SegmentIterator {
	return &SegmentIterator{r: r, offset: segmentHeaderSize}
}

func (it *SegmentIterator) Next() (Entry, bool, error) {
	if it.offset >= it.r.dataEnd() {
		return Entry{}, false, nil
	}
	e, next, err := it.r.readRecordAt(it.offset)
	if err == io.EOF {
		return Entry{}, false, nil
	}
	if err != nil {
		return Entry{}, false, err
	}
	it.offset = next
	return e, true, nil
}

func (it *SegmentIterator) Close() error { return nil }
