// Package wal implements a small append-only log with CRC framing and
// replay that tolerates a torn final write.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

const (
	frameHeader = 8
	maxPayload  = 16 << 20
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt marks damage that is not a torn tail.
var ErrCorrupt = errors.New("wal: corrupt record")

// Writer appends framed records. Sync is called before Append returns, so a
// successful Append is a durable acknowledgement.
type Writer struct {
	mu sync.Mutex
	f  *os.File
}

// OpenWriter opens or creates a WAL in append mode.
func OpenWriter(path string) (*Writer, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	return &Writer{f: f}, nil
}

// Append durably writes one payload.
func (w *Writer) Append(payload []byte) error {
	return w.AppendBatch([][]byte{payload})
}

// AppendBatch durably appends a group of frames with one Sync. No frame in the
// batch is acknowledged until the shared Sync succeeds.
func (w *Writer) AppendBatch(payloads [][]byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, payload := range payloads {
		if len(payload) > maxPayload {
			return fmt.Errorf("wal: payload too large: %d", len(payload))
		}
		var head [frameHeader]byte
		binary.LittleEndian.PutUint32(head[0:4], uint32(len(payload)))
		binary.LittleEndian.PutUint32(head[4:8], crc32.Checksum(payload, castagnoli))
		if _, err := w.f.Write(head[:]); err != nil {
			return err
		}
		if _, err := w.f.Write(payload); err != nil {
			return err
		}
	}
	return w.f.Sync()
}

// Replace atomically replaces a small checkpoint-like file with one framed
// record. It is used for crash-safe metadata snapshots.
func Replace(path string, payload []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	var head [frameHeader]byte
	binary.LittleEndian.PutUint32(head[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(head[4:8], crc32.Checksum(payload, castagnoli))
	if _, err = f.Write(head[:]); err == nil {
		_, err = f.Write(payload)
	}
	if err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(tmp, path)
	}
	if err == nil {
		err = syncDir(dirOf(path))
	}
	if err != nil {
		_ = os.Remove(tmp)
	}
	return err
}

// Close closes the underlying file.
func (w *Writer) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}

// ReadAll returns every complete, CRC-valid record. A short or partial final
// frame is treated as a torn append and ignored. Damage inside a complete
// frame is reported as ErrCorrupt.
func ReadAll(path string) ([][]byte, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var out [][]byte
	var head [frameHeader]byte
	for {
		if _, err := io.ReadFull(f, head[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return out, nil
			}
			return out, err
		}
		n := binary.LittleEndian.Uint32(head[0:4])
		want := binary.LittleEndian.Uint32(head[4:8])
		if n > maxPayload {
			return out, fmt.Errorf("%w: payload length %d", ErrCorrupt, n)
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(f, payload); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return out, nil
			}
			return out, err
		}
		if got := crc32.Checksum(payload, castagnoli); got != want {
			return out, fmt.Errorf("%w: crc %08x want %08x", ErrCorrupt, got, want)
		}
		out = append(out, payload)
	}
}

func syncDir(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return f.Sync()
}

func dirOf(path string) string {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '/' {
			if i == 0 {
				return "/"
			}
			return path[:i]
		}
	}
	return "."
}
