package lsm

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

type walFile struct {
	path string
	f    *os.File
	size int64
}

func createWAL(dir string, id uint64) (*walFile, error) {
	path := filepath.Join(dir, fmt.Sprintf("wal-%020d.log", id))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syncDir(dir); err != nil {
		_ = f.Close()
		return nil, err
	}
	return &walFile{path: path, f: f}, nil
}

func (w *walFile) appendRecords(records []record) error {
	var frame []byte
	for _, r := range records {
		frame = appendFrame(frame, encodeRecord(r))
	}
	if len(frame) == 0 {
		return nil
	}
	for len(frame) > 0 {
		n, err := w.f.Write(frame)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		w.size += int64(n)
		frame = frame[n:]
	}
	return nil
}

func (w *walFile) sync(cfg Config) error {
	if !cfg.SyncWAL {
		return nil
	}
	if cfg.Fsync != nil {
		return cfg.Fsync(w.f)
	}
	return w.f.Sync()
}

func (w *walFile) close() error {
	if w == nil || w.f == nil {
		return nil
	}
	return w.f.Close()
}

type walReplayInfo struct {
	Records int
	Torn    int
	Size    int64
}

// replayWAL accepts the longest valid prefix. An incomplete or checksum-bad
// final frame is a torn tail; corruption in the middle is reported.
func replayWAL(path string, maxFrame int64, fn func(record) error) (walReplayInfo, error) {
	var info walReplayInfo
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return info, err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return info, err
	}
	info.Size = st.Size()
	var off int64
	var hdr [frameHeaderSize]byte
	for off < st.Size() {
		remaining := st.Size() - off
		if remaining < frameHeaderSize {
			info.Torn++
			break
		}
		if _, err := f.ReadAt(hdr[:], off); err != nil {
			return info, err
		}
		n := int64(binary.LittleEndian.Uint32(hdr[0:4]))
		sum := binary.LittleEndian.Uint32(hdr[4:8])
		if n == 0 || n > maxFrame {
			if remaining == frameHeaderSize {
				info.Torn++
				break
			}
			return info, fmt.Errorf("%w: invalid frame length %d", ErrCorruptWAL, n)
		}
		if n > remaining-frameHeaderSize {
			info.Torn++
			break
		}
		payload := make([]byte, n)
		if _, err := f.ReadAt(payload, off+frameHeaderSize); err != nil {
			return info, err
		}
		frameEnd := off + frameHeaderSize + n
		if err := validateFrame(payload, sum); err != nil {
			if frameEnd == st.Size() {
				info.Torn++
				break
			}
			return info, fmt.Errorf("%w at offset %d", ErrCorruptWAL, off)
		}
		r, err := decodeRecord(payload)
		if err != nil {
			return info, err
		}
		if err := fn(r); err != nil {
			return info, err
		}
		info.Records++
		off = frameEnd
	}
	if off < st.Size() {
		if err := f.Truncate(off); err != nil {
			return info, err
		}
		if err := f.Sync(); err != nil {
			return info, err
		}
		info.Size = off
	}
	return info, nil
}

func syncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}
