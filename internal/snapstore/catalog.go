package snapstore

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const (
	catalogHeaderBytes = 8
	maxCatalogRecord   = 32 << 20
)

var catalogCRC = crc32.MakeTable(crc32.Castagnoli)

type catalogEntry struct {
	Key   string `json:"key"`
	Block string `json:"block"`
	Size  int64  `json:"size"`
}

type catalogRecord struct {
	Type string `json:"type"`

	Entries []catalogEntry `json:"entries,omitempty"`

	ID        string            `json:"id,omitempty"`
	CreatedAt int64             `json:"created_at,omitempty"`
	ExpiresAt int64             `json:"expires_at,omitempty"`
	Keys      map[string]string `json:"keys,omitempty"`
	Reason    string            `json:"reason,omitempty"`
	At        int64             `json:"at,omitempty"`
}

type catalogLog struct {
	path string
	file *os.File
	sync bool
}

func openCatalog(path string, syncWrites bool) (*catalogLog, []catalogRecord, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, nil, err
	}
	records, validEnd, err := replayCatalog(file)
	if err != nil {
		_ = file.Close()
		return nil, nil, err
	}
	if info, statErr := file.Stat(); statErr == nil && info.Size() > validEnd {
		if truncErr := file.Truncate(validEnd); truncErr != nil {
			_ = file.Close()
			return nil, nil, truncErr
		}
	}
	if _, err := file.Seek(0, io.SeekEnd); err != nil {
		_ = file.Close()
		return nil, nil, err
	}
	return &catalogLog{path: path, file: file, sync: syncWrites}, records, nil
}

func replayCatalog(file *os.File) ([]catalogRecord, int64, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, 0, err
	}
	size := info.Size()
	records := make([]catalogRecord, 0, 1024)
	var offset int64
	var header [catalogHeaderBytes]byte
	for offset < size {
		n, readErr := file.ReadAt(header[:], offset)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, offset, readErr
		}
		if n != len(header) {
			return records, offset, nil
		}
		sizeField := binary.LittleEndian.Uint32(header[0:4])
		wantCRC := binary.LittleEndian.Uint32(header[4:8])
		if sizeField == 0 || sizeField > maxCatalogRecord {
			return nil, offset, fmt.Errorf("%w: invalid record length %d at %d", ErrCorruptCatalog, sizeField, offset)
		}
		payload := make([]byte, sizeField)
		n, readErr = file.ReadAt(payload, offset+catalogHeaderBytes)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return nil, offset, readErr
		}
		if n != int(sizeField) {
			return records, offset, nil
		}
		if crc32.Checksum(payload, catalogCRC) != wantCRC {
			if offset+catalogHeaderBytes+int64(sizeField) >= size {
				return records, offset, nil
			}
			return nil, offset, fmt.Errorf("%w: checksum mismatch at %d", ErrCorruptCatalog, offset)
		}
		var record catalogRecord
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, offset, fmt.Errorf("%w: decode at %d: %v", ErrCorruptCatalog, offset, err)
		}
		records = append(records, record)
		offset += catalogHeaderBytes + int64(sizeField)
	}
	return records, offset, nil
}

func (l *catalogLog) append(record catalogRecord) error {
	if err := l.appendNoSync(record); err != nil {
		return err
	}
	if l.sync {
		return l.file.Sync()
	}
	return nil
}

// appendNoSync is used for reclaim bookkeeping. Losing this record only causes
// a safe retry after restart; it must never be used for create/retire records.
func (l *catalogLog) appendNoSync(record catalogRecord) error {
	payload, err := json.Marshal(record)
	if err != nil {
		return err
	}
	if len(payload) > maxCatalogRecord {
		return fmt.Errorf("snapstore: catalog record too large: %d", len(payload))
	}
	frame := make([]byte, catalogHeaderBytes+len(payload))
	binary.LittleEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[4:8], crc32.Checksum(payload, catalogCRC))
	copy(frame[catalogHeaderBytes:], payload)
	if _, err := l.file.Write(frame); err != nil {
		return err
	}
	return nil
}

func (l *catalogLog) close() error {
	if l == nil || l.file == nil {
		return nil
	}
	if l.sync {
		if err := l.file.Sync(); err != nil {
			_ = l.file.Close()
			return err
		}
	}
	err := l.file.Close()
	l.file = nil
	return err
}

func syncDir(path string) error {
	file, err := os.Open(filepath.Clean(path))
	if err != nil {
		return err
	}
	defer file.Close()
	return file.Sync()
}
