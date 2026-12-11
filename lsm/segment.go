package lsm

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"hash/crc32"
	"os"
	"path/filepath"
	"time"
)

const (
	segmentMagic         = "LSMSEG01"
	segmentFormatVersion = uint16(1)
	segmentHeaderSize    = 20
	segmentFooterSize    = 38
)

// SegmentMeta is the manifest-visible identity of one immutable segment.
type SegmentMeta struct {
	ID        uint64    `json:"id"`
	FileName  string    `json:"file_name"`
	Size      int64     `json:"size"`
	Count     uint64    `json:"count"`
	MinKey    []byte    `json:"min_key,omitempty"`
	MaxKey    []byte    `json:"max_key,omitempty"`
	MinSeq    uint64    `json:"min_seq"`
	MaxSeq    uint64    `json:"max_seq"`
	Kind      string    `json:"kind"`
	IngestID  string    `json:"ingest_id,omitempty"`
	SHA256    string    `json:"sha256,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

func (m SegmentMeta) Path(dir string) string {
	return filepath.Join(dir, m.FileName)
}

// SegmentInfo is returned after a segment is durably written.
type SegmentInfo struct {
	ID     uint64
	Size   int64
	Count  uint64
	MinKey []byte
	MaxKey []byte
	MinSeq uint64
	MaxSeq uint64
	SHA256 string
}

type IndexEntry struct {
	Key    []byte
	Offset int64
}

// SegmentWriter streams sorted entries into one immutable segment file.
type SegmentWriter struct {
	f        *os.File
	path     string
	id       uint64
	interval int
	offset   int64
	count    uint64
	index    []IndexEntry
	firstKey []byte
	lastKey  []byte
	minSeq   uint64
	maxSeq   uint64
	hasher   hash.Hash
	finished bool
}

// CreateSegment creates and initializes a segment at path.
func CreateSegment(path string, id uint64, indexInterval int) (*SegmentWriter, error) {
	if indexInterval <= 0 {
		indexInterval = 32
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	w := &SegmentWriter{
		f:        f,
		path:     path,
		id:       id,
		interval: indexInterval,
		offset:   segmentHeaderSize,
		hasher:   sha256.New(),
	}
	header := make([]byte, segmentHeaderSize)
	copy(header[0:8], segmentMagic)
	binary.LittleEndian.PutUint16(header[8:10], segmentFormatVersion)
	binary.LittleEndian.PutUint16(header[10:12], 0)
	binary.LittleEndian.PutUint64(header[12:20], id)
	if _, err := f.Write(header); err != nil {
		_ = f.Close()
		return nil, err
	}
	return w, nil
}

// Add appends one entry. Keys must be non-decreasing; equal adjacent keys are
// permitted so callers can implement explicit coalescing policy.
func (w *SegmentWriter) Add(e Entry) error {
	if w.finished {
		return ErrClosed
	}
	if len(e.Key) == 0 {
		return ErrInvalidSegment
	}
	if len(w.lastKey) > 0 && bytes.Compare(e.Key, w.lastKey) < 0 {
		return ErrOutOfOrder
	}
	if w.count%uint64(w.interval) == 0 {
		w.index = append(w.index, IndexEntry{Key: append([]byte(nil), e.Key...), Offset: w.offset})
	}
	frame, err := encodeRecordFrame(e)
	if err != nil {
		return err
	}
	n, err := w.f.Write(frame)
	if err != nil {
		return err
	}
	if n != len(frame) {
		return ErrInvalidSegment
	}
	_, _ = w.hasher.Write(frame)
	w.offset += int64(len(frame))
	w.count++
	if w.count == 1 {
		w.firstKey = append([]byte(nil), e.Key...)
		w.minSeq = e.Seq
		w.maxSeq = e.Seq
	} else {
		if e.Seq < w.minSeq {
			w.minSeq = e.Seq
		}
		if e.Seq > w.maxSeq {
			w.maxSeq = e.Seq
		}
	}
	w.lastKey = append(w.lastKey[:0], e.Key...)
	return nil
}

// Finish writes the sparse index and fixed footer, fsyncs and closes the file.
func (w *SegmentWriter) Finish() (SegmentInfo, error) {
	if w.finished {
		return SegmentInfo{}, ErrClosed
	}
	if w.count == 0 {
		_ = w.f.Close()
		return SegmentInfo{}, ErrInvalidSegment
	}
	var indexBlock bytes.Buffer
	for _, entry := range w.index {
		indexBlock.Write(encodeIndexEntry(entry.Key, entry.Offset))
	}
	indexBytes := indexBlock.Bytes()
	indexOffset := w.offset
	if _, err := w.f.Write(indexBytes); err != nil {
		_ = w.f.Close()
		return SegmentInfo{}, err
	}
	w.offset += int64(len(indexBytes))
	indexCRC := crc32.ChecksumIEEE(indexBytes)

	footer := make([]byte, segmentFooterSize)
	binary.LittleEndian.PutUint64(footer[0:8], uint64(indexOffset))
	binary.LittleEndian.PutUint64(footer[8:16], uint64(len(w.index)))
	binary.LittleEndian.PutUint32(footer[16:20], indexCRC)
	binary.LittleEndian.PutUint64(footer[20:28], w.id)
	binary.LittleEndian.PutUint16(footer[28:30], segmentFormatVersion)
	copy(footer[30:38], segmentMagic)
	if _, err := w.f.Write(footer); err != nil {
		_ = w.f.Close()
		return SegmentInfo{}, err
	}
	w.offset += segmentFooterSize
	if err := w.f.Sync(); err != nil {
		_ = w.f.Close()
		return SegmentInfo{}, err
	}
	if err := w.f.Close(); err != nil {
		return SegmentInfo{}, err
	}
	w.finished = true
	return SegmentInfo{
		ID:     w.id,
		Size:   w.offset,
		Count:  w.count,
		MinKey: append([]byte(nil), w.firstKey...),
		MaxKey: append([]byte(nil), w.lastKey...),
		MinSeq: w.minSeq,
		MaxSeq: w.maxSeq,
		SHA256: hex.EncodeToString(w.hasher.Sum(nil)),
	}, nil
}

// Abort closes and removes an unfinished segment.
func (w *SegmentWriter) Abort() {
	if !w.finished && w.f != nil {
		_ = w.f.Close()
	}
	if w.path != "" {
		_ = os.Remove(w.path)
	}
}
