package lsm

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"
)

// openSSTable reads the footer and trailing index without loading record bytes.
func openSSTable(path string, level, id uint64) (*SSTable, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() < sstMagicLen+sstFooterLen {
		return nil, fmt.Errorf("sst: %s too small", path)
	}
	var magic [sstMagicLen]byte
	if _, err := io.ReadFull(f, magic[:]); err != nil {
		return nil, err
	}
	if string(magic[:]) != sstMagic {
		return nil, fmt.Errorf("sst: bad magic in %s", path)
	}
	var footer [sstFooterLen]byte
	if _, err := f.ReadAt(footer[:], info.Size()-sstFooterLen); err != nil {
		return nil, err
	}
	indexOffset := int64(binary.LittleEndian.Uint64(footer[0:8]))
	indexBytes := int(binary.LittleEndian.Uint32(footer[8:12]))
	indexCRC := binary.LittleEndian.Uint32(footer[12:16])
	if string(footer[16:24]) != sstTailMagic {
		return nil, fmt.Errorf("sst: bad footer magic in %s", path)
	}
	if indexOffset < sstMagicLen || indexBytes <= 0 || indexOffset+int64(indexBytes)+sstFooterLen != info.Size() {
		return nil, fmt.Errorf("sst: bad index location in %s", path)
	}
	indexBuf := make([]byte, indexBytes)
	if _, err := f.ReadAt(indexBuf, indexOffset); err != nil {
		return nil, err
	}
	if crc32.Checksum(indexBuf, crcTable) != indexCRC {
		return nil, fmt.Errorf("sst: index checksum mismatch in %s", path)
	}
	idx := 0
	count := int(binary.LittleEndian.Uint32(indexBuf[idx : idx+4]))
	idx += 4
	largestLen := int(binary.LittleEndian.Uint32(indexBuf[idx : idx+4]))
	idx += 4
	if largestLen < 0 || idx+largestLen > len(indexBuf) {
		return nil, fmt.Errorf("sst: bad largest key in %s", path)
	}
	largest := append([]byte(nil), indexBuf[idx:idx+largestLen]...)
	idx += largestLen
	entries := make([]blockIndexEntry, 0, count)
	for i := 0; i < count; i++ {
		if idx+4 > len(indexBuf) {
			return nil, fmt.Errorf("sst: truncated index in %s", path)
		}
		keyLen := int(binary.LittleEndian.Uint32(indexBuf[idx : idx+4]))
		idx += 4
		if keyLen <= 0 || idx+keyLen+12 > len(indexBuf) {
			return nil, fmt.Errorf("sst: bad index key in %s", path)
		}
		firstKey := append([]byte(nil), indexBuf[idx:idx+keyLen]...)
		idx += keyLen
		offset := int64(binary.LittleEndian.Uint64(indexBuf[idx : idx+8]))
		idx += 8
		payloadLen := binary.LittleEndian.Uint32(indexBuf[idx : idx+4])
		idx += 4
		entries = append(entries, blockIndexEntry{firstKey: firstKey, offset: offset, payloadLen: payloadLen})
	}
	if idx != len(indexBuf) {
		return nil, fmt.Errorf("sst: index has %d trailing bytes in %s", len(indexBuf)-idx, path)
	}
	if len(entries) == 0 {
		return nil, fmt.Errorf("sst: empty table %s", path)
	}
	return &SSTable{
		id:       id,
		level:    int(level),
		path:     path,
		size:     info.Size(),
		index:    entries,
		smallest: append([]byte(nil), entries[0].firstKey...),
		largest:  largest,
	}, nil
}

// parseBlock decodes all records in one verified block payload.
func parseBlock(payload []byte) ([]Entry, error) {
	var out []Entry
	pos := 0
	for pos < len(payload) {
		if len(payload)-pos < 17 {
			return nil, fmt.Errorf("sst: truncated record header at %d", pos)
		}
		kind := Kind(payload[pos])
		keyLen := int(binary.LittleEndian.Uint32(payload[pos+1 : pos+5]))
		valLen := int(binary.LittleEndian.Uint32(payload[pos+5 : pos+9]))
		seq := binary.LittleEndian.Uint64(payload[pos+9 : pos+17])
		pos += 17
		if kind != KindPut && kind != KindDelete {
			return nil, fmt.Errorf("sst: bad record kind %d", kind)
		}
		if keyLen <= 0 || keyLen > 1<<28 || valLen > 1<<30 || pos+keyLen+valLen > len(payload) {
			return nil, fmt.Errorf("sst: impossible record lengths key=%d val=%d", keyLen, valLen)
		}
		key := append([]byte(nil), payload[pos:pos+keyLen]...)
		pos += keyLen
		value := append([]byte(nil), payload[pos:pos+valLen]...)
		pos += valLen
		out = append(out, Entry{Key: key, Value: value, Seq: seq, Kind: kind})
	}
	return out, nil
}

func (t *SSTable) readBlock(e blockIndexEntry) ([]Entry, error) {
	f, err := os.Open(t.path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	payload := make([]byte, e.payloadLen)
	if _, err := f.ReadAt(payload, e.offset); err != nil {
		return nil, err
	}
	var trailer [8]byte
	if _, err := f.ReadAt(trailer[:], e.offset+int64(e.payloadLen)); err != nil {
		return nil, err
	}
	wantCRC := binary.LittleEndian.Uint32(trailer[0:4])
	trailerLen := binary.LittleEndian.Uint32(trailer[4:8])
	if trailerLen != e.payloadLen {
		return nil, fmt.Errorf("sst: block length mismatch in %s", t.path)
	}
	if crc32.Checksum(payload, crcTable) != wantCRC {
		return nil, fmt.Errorf("sst: block checksum mismatch in %s", t.path)
	}
	return parseBlock(payload)
}

// lookupAt returns the winning version of key at snapSeq within this table.
// Records are (key asc, seq desc), so the first eligible record wins.
func (t *SSTable) lookupAt(key []byte, snapSeq uint64) (Entry, bool) {
	blockIdx := sort.Search(len(t.index), func(i int) bool {
		return bytes.Compare(t.index[i].firstKey, key) > 0
	}) - 1
	if blockIdx < 0 {
		return Entry{}, false
	}
	records, err := t.readBlock(t.index[blockIdx])
	if err != nil {
		return Entry{}, false
	}
	for _, record := range records {
		if !bytes.Equal(record.Key, key) {
			if bytes.Compare(record.Key, key) > 0 {
				return Entry{}, false
			}
			continue
		}
		if record.Seq <= snapSeq {
			return record, true
		}
	}
	return Entry{}, false
}

// tableSource streams every record of the table in stored order.
type tableSource struct {
	table   *SSTable
	file    *os.File
	block   []Entry
	pos     int
	blockNo int
	readErr error
}

func (t *SSTable) source() (*tableSource, error) {
	file, err := os.Open(t.path)
	if err != nil {
		return nil, err
	}
	return &tableSource{table: t, file: file}, nil
}

func (s *tableSource) next() (Entry, error) {
	if s.readErr != nil {
		return Entry{}, s.readErr
	}
	for s.pos >= len(s.block) {
		if s.blockNo >= len(s.table.index) {
			return Entry{}, io.EOF
		}
		entry := s.table.index[s.blockNo]
		payload := make([]byte, entry.payloadLen)
		if _, err := s.file.ReadAt(payload, entry.offset); err != nil {
			s.readErr = err
			return Entry{}, err
		}
		var trailer [8]byte
		if _, err := s.file.ReadAt(trailer[:], entry.offset+int64(entry.payloadLen)); err != nil {
			s.readErr = err
			return Entry{}, err
		}
		wantCRC := binary.LittleEndian.Uint32(trailer[0:4])
		trailerLen := binary.LittleEndian.Uint32(trailer[4:8])
		if trailerLen != entry.payloadLen || crc32.Checksum(payload, crcTable) != wantCRC {
			s.readErr = ErrBadBackup
			return Entry{}, fmt.Errorf("sst: block checksum/length mismatch in %s", s.table.path)
		}
		records, err := parseBlock(payload)
		if err != nil {
			s.readErr = err
			return Entry{}, err
		}
		s.block = records
		s.pos = 0
		s.blockNo++
	}
	entry := s.block[s.pos]
	s.pos++
	return entry, nil
}

func (s *tableSource) close() error {
	if s.file != nil {
		return s.file.Close()
	}
	return nil
}
