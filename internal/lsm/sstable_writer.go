package lsm

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
)

// blockIndexEntry locates one data block. firstKey is the first record key in
// the block; blocks are key-sorted, so the index supports block-level seek.
type blockIndexEntry struct {
	firstKey   []byte
	offset     int64
	payloadLen uint32
}

// SSTable is the in-memory metadata for one immutable sorted table. Record
// bytes are never loaded wholesale; readers stream blocks.
type SSTable struct {
	id       uint64
	level    int
	path     string
	size     int64
	count    int64
	smallest []byte
	largest  []byte
	index    []blockIndexEntry

	// refs and removed are guarded by Engine.mu. A table with refs>0 is pinned
	// by an active snapshot and its file must survive compaction unlinking.
	refs    int
	removed bool
}

func (t *SSTable) ID() uint64   { return t.id }
func (t *SSTable) Level() int   { return t.level }
func (t *SSTable) Path() string { return t.path }
func (t *SSTable) Count() int64 { return t.count }
func (t *SSTable) Size() int64  { return t.size }

// sstWriter writes one SST as sorted versioned records grouped into CRC'd
// blocks. Output goes to a .tmp file and is atomically renamed on finish.
type sstWriter struct {
	id          uint64
	level       int
	finalPath   string
	tmpPath     string
	file        *os.File
	blockTarget int
	block       []byte
	index       []blockIndexEntry
	count       int64
	fileBytes   int64
	firstKey    []byte
	largestKey  []byte
}

func newSSTWriter(dir string, level int, id uint64, blockTarget int) (*sstWriter, error) {
	if blockTarget <= 0 {
		blockTarget = 64 << 10
	}
	finalPath := filepath.Join(dir, fmt.Sprintf(sstFilePattern, level, id))
	tmpPath := finalPath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o640)
	if err != nil {
		return nil, err
	}
	if _, err := f.WriteString(sstMagic); err != nil {
		f.Close()
		os.Remove(tmpPath)
		return nil, err
	}
	return &sstWriter{
		id:          id,
		level:       level,
		finalPath:   finalPath,
		tmpPath:     tmpPath,
		file:        f,
		blockTarget: blockTarget,
		fileBytes:   int64(sstMagicLen),
	}, nil
}

// add appends one entry; the caller must feed entries in (key asc, seq desc)
// order for a memtable flush or the deduped order produced by compaction.
func (w *sstWriter) add(entry Entry) error {
	if len(entry.Key) == 0 {
		return ErrEmptyKey
	}
	if len(w.block) == 0 {
		w.firstKey = append(w.firstKey, entry.Key...)
	}
	w.largestKey = append(w.largestKey[:0], entry.Key...)

	var hdr [17]byte
	hdr[0] = byte(entry.Kind)
	binary.LittleEndian.PutUint32(hdr[1:5], uint32(len(entry.Key)))
	binary.LittleEndian.PutUint32(hdr[5:9], uint32(len(entry.Value)))
	binary.LittleEndian.PutUint64(hdr[9:17], entry.Seq)

	w.block = append(w.block, hdr[:]...)
	w.block = append(w.block, entry.Key...)
	w.block = append(w.block, entry.Value...)
	w.count++

	if len(w.block) >= w.blockTarget {
		return w.flushBlock()
	}
	return nil
}

func (w *sstWriter) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	payload := w.block
	offset := w.fileBytes

	crc := crc32.Checksum(payload, crcTable)
	var trailer [8]byte
	binary.LittleEndian.PutUint32(trailer[0:4], crc)
	binary.LittleEndian.PutUint32(trailer[4:8], uint32(len(payload)))

	if _, err := w.file.Write(payload); err != nil {
		return err
	}
	if _, err := w.file.Write(trailer[:]); err != nil {
		return err
	}
	w.fileBytes += int64(len(payload) + len(trailer))

	first := make([]byte, len(w.firstKey))
	copy(first, w.firstKey)
	w.index = append(w.index, blockIndexEntry{
		firstKey:   first,
		offset:     offset,
		payloadLen: uint32(len(payload)),
	})
	w.block = w.block[:0]
	w.firstKey = w.firstKey[:0]
	return nil
}

// finish writes the index section and footer, closes and atomically publishes.
func (w *sstWriter) finish(level int, id uint64) (*SSTable, error) {
	if w.file == nil {
		return nil, nil
	}
	if err := w.flushBlock(); err != nil {
		w.abort()
		return nil, err
	}
	if w.count == 0 {
		_ = w.file.Close()
		os.Remove(w.tmpPath)
		w.file = nil
		return nil, nil
	}

	var indexBuf []byte
	countBuf := make([]byte, 4)
	binary.LittleEndian.PutUint32(countBuf, uint32(len(w.index)))
	indexBuf = append(indexBuf, countBuf...)
	largestLen := make([]byte, 4)
	binary.LittleEndian.PutUint32(largestLen, uint32(len(w.largestKey)))
	indexBuf = append(indexBuf, largestLen...)
	indexBuf = append(indexBuf, w.largestKey...)
	for _, entry := range w.index {
		lenBuf := make([]byte, 4)
		binary.LittleEndian.PutUint32(lenBuf, uint32(len(entry.firstKey)))
		indexBuf = append(indexBuf, lenBuf...)
		indexBuf = append(indexBuf, entry.firstKey...)
		offBuf := make([]byte, 8)
		binary.LittleEndian.PutUint64(offBuf, uint64(entry.offset))
		indexBuf = append(indexBuf, offBuf...)
		lenPL := make([]byte, 4)
		binary.LittleEndian.PutUint32(lenPL, entry.payloadLen)
		indexBuf = append(indexBuf, lenPL...)
	}
	indexCRC := crc32.Checksum(indexBuf, crcTable)
	indexOffset := w.fileBytes
	if _, err := w.file.Write(indexBuf); err != nil {
		w.abort()
		return nil, err
	}
	w.fileBytes += int64(len(indexBuf))

	var footer [sstFooterLen]byte
	binary.LittleEndian.PutUint64(footer[0:8], uint64(indexOffset))
	binary.LittleEndian.PutUint32(footer[8:12], uint32(len(indexBuf)))
	binary.LittleEndian.PutUint32(footer[12:16], indexCRC)
	copy(footer[16:24], sstTailMagic)
	if _, err := w.file.Write(footer[:]); err != nil {
		w.abort()
		return nil, err
	}
	if err := w.file.Sync(); err != nil {
		w.abort()
		return nil, err
	}
	if err := w.file.Close(); err != nil {
		w.file = nil
		os.Remove(w.tmpPath)
		return nil, err
	}
	w.file = nil
	if err := os.Rename(w.tmpPath, w.finalPath); err != nil {
		os.Remove(w.tmpPath)
		return nil, err
	}
	info, err := os.Stat(w.finalPath)
	if err != nil {
		return nil, err
	}
	table := &SSTable{
		id:       id,
		level:    level,
		path:     w.finalPath,
		size:     info.Size(),
		count:    w.count,
		smallest: append([]byte(nil), w.index[0].firstKey...),
		largest:  append([]byte(nil), w.largestKey...),
		index:    w.index,
	}
	return table, nil
}

func (w *sstWriter) abort() {
	if w.file != nil {
		_ = w.file.Close()
		w.file = nil
	}
	_ = os.Remove(w.tmpPath)
}
