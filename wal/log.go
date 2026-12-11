package wal

import (
	"fmt"
	"os"
	"sync"
)

// Log is a file-backed WAL with in-place block replacement support.
type Log struct {
	path string
	mu   sync.Mutex
}

// Create creates or truncates a WAL file.
func Create(path string) (*Log, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	if err := file.Close(); err != nil {
		return nil, err
	}
	return &Log{path: path}, nil
}

// Open opens an existing WAL file.
func Open(path string) (*Log, error) {
	if _, err := os.Stat(path); err != nil {
		return nil, err
	}
	return &Log{path: path}, nil
}

// Path returns the WAL path.
func (l *Log) Path() string { return l.path }

// AppendFrame appends one encoded block and returns its offset.
func (l *Log) AppendFrame(header Header, payload []byte) (int64, error) {
	frame, err := EncodeFrame(header, payload)
	if err != nil {
		return 0, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	file, err := os.OpenFile(l.path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return 0, err
	}
	offset := info.Size()
	n, err := file.Write(frame)
	if err != nil {
		return offset, err
	}
	if n != len(frame) {
		return offset, fmt.Errorf("wal: short write %d/%d", n, len(frame))
	}
	if err := file.Sync(); err != nil {
		return offset, err
	}
	return offset, nil
}

// ReplaceFrameAt replaces exactly one block at offset. The replacement must use
// the same encoded span so neighboring blocks and file length remain unchanged.
func (l *Log) ReplaceFrameAt(offset int64, header Header, payload []byte) error {
	frame, err := EncodeFrame(header, payload)
	if err != nil {
		return err
	}
	if offset < 0 {
		return fmt.Errorf("%w: negative offset", ErrInvalidFrame)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	file, err := os.OpenFile(l.path, os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	defer file.Close()

	var rawHeader [HeaderSize]byte
	if _, err := file.ReadAt(rawHeader[:], offset); err != nil {
		return fmt.Errorf("read old block header: %w", err)
	}
	oldHeader, err := DecodeHeader(rawHeader[:])
	if err != nil {
		return fmt.Errorf("locate old block at %d: %w", offset, err)
	}
	oldSpan := FrameLength(int(oldHeader.DataLength))
	if len(frame) != oldSpan {
		return fmt.Errorf("%w: old=%d new=%d at offset %d",
			ErrLengthMismatch, oldSpan, len(frame), offset)
	}

	if _, err := file.WriteAt(frame, offset); err != nil {
		return fmt.Errorf("replace block at %d: %w", offset, err)
	}
	if err := file.Sync(); err != nil {
		return err
	}
	return nil
}

// ReplaceFrameFile is a convenience wrapper for ReplaceFrameAt.
func ReplaceFrameFile(path string, offset int64, header Header, payload []byte) error {
	log, err := Open(path)
	if err != nil {
		return err
	}
	return log.ReplaceFrameAt(offset, header, payload)
}
