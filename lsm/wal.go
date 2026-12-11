package lsm

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// WAL is one append-only frame log owned by a memtable generation.
type WAL struct {
	path string
	f    *os.File
	mu   sync.Mutex
	sync bool
}

func CreateWAL(path string, syncWAL bool) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &WAL{path: path, f: f, sync: syncWAL}, nil
}

func (w *WAL) Path() string { return w.path }

func (w *WAL) Append(e Entry) error {
	frame, err := encodeRecordFrame(e)
	if err != nil {
		return err
	}
	w.mu.Lock()
	n, err := w.f.Write(frame)
	if err == nil && n != len(frame) {
		err = ErrInvalidSegment
	}
	if err == nil && w.sync {
		err = w.f.Sync()
	}
	w.mu.Unlock()
	return err
}

func (w *WAL) Sync() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Sync()
}

func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}

// ReplayWAL replays complete frames. A torn final frame from a crash is ignored.
func ReplayWAL(path string, visit func(Entry) error) error {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	for {
		var lenBuf [4]byte
		n, err := io.ReadFull(f, lenBuf[:])
		if err == io.EOF || (err == io.ErrUnexpectedEOF && n == 0) {
			return nil
		}
		if err == io.ErrUnexpectedEOF {
			return nil // torn length prefix
		}
		if err != nil {
			return err
		}
		payloadLen := int(binary.LittleEndian.Uint32(lenBuf[:]))
		if payloadLen <= 0 || uint32(payloadLen) > maxFramePayload {
			return ErrInvalidSegment
		}
		frame := make([]byte, payloadLen+4)
		if _, err := io.ReadFull(f, frame); err != nil {
			return nil // torn payload or CRC suffix
		}
		wantCRC := binary.LittleEndian.Uint32(frame[payloadLen:])
		if crc32.ChecksumIEEE(frame[:payloadLen]) != wantCRC {
			return ErrInvalidSegment
		}
		e, err := decodeRecordPayload(frame[:payloadLen])
		if err != nil {
			return err
		}
		if err := visit(e); err != nil {
			return err
		}
	}
}

func listWALFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) == ".log" && len(entry.Name()) > 4 && entry.Name()[:4] == "wal-" {
			paths = append(paths, filepath.Join(dir, entry.Name()))
		}
	}
	sort.Strings(paths)
	return paths, nil
}

func fsyncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func removeFileAndDirSync(path string) error {
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return fsyncDir(filepath.Dir(path))
}
