package pipe

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Spill is a per-sink on-disk FIFO overflow store. Results that do not fit
// in the sink's memory quota are appended here and replayed in order, so a
// slow or paused receiver never holds shared buffer memory hostage.
type Spill struct {
	mu     sync.Mutex
	f      *os.File
	w      *bufio.Writer
	readAt int64
	count  int64
	path   string
}

// OpenSpill creates a spill file under dir.
func OpenSpill(dir, name string) (*Spill, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	p := filepath.Join(dir, name+".spill")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &Spill{f: f, w: bufio.NewWriterSize(f, 64<<10), path: p}, nil
}

// Len returns the number of records currently stored.
func (s *Spill) Len() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.count
}

var spillHeader = make([]byte, 8+8+8+4)

// Append encodes and appends one result to the spill file.
func (s *Spill) Append(r *Result) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	binary.LittleEndian.PutUint64(spillHeader[0:8], r.ID)
	binary.LittleEndian.PutUint64(spillHeader[8:16], r.Seq)
	binary.LittleEndian.PutUint64(spillHeader[16:24], uint64(r.EnqueuedAt.UnixNano()))
	binary.LittleEndian.PutUint32(spillHeader[24:28], uint32(len(r.Payload)))
	if _, err := s.w.Write(spillHeader); err != nil {
		return err
	}
	if _, err := s.w.Write(r.Payload); err != nil {
		return err
	}
	s.count++
	return nil
}

// Next reads the oldest spilled result. Returns io.EOF when drained.
func (s *Spill) Next() (*Result, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.count == 0 {
		return nil, io.EOF
	}
	if err := s.w.Flush(); err != nil {
		return nil, err
	}
	hdr := make([]byte, len(spillHeader))
	if _, err := s.f.ReadAt(hdr, s.readAt); err != nil {
		return nil, err
	}
	n := binary.LittleEndian.Uint32(hdr[24:28])
	payload := make([]byte, n)
	if _, err := s.f.ReadAt(payload, s.readAt+int64(len(hdr))); err != nil {
		return nil, err
	}
	s.readAt += int64(len(hdr)) + int64(n)
	s.count--
	return &Result{
		ID:         binary.LittleEndian.Uint64(hdr[0:8]),
		Seq:        binary.LittleEndian.Uint64(hdr[8:16]),
		EnqueuedAt: time.Unix(0, int64(binary.LittleEndian.Uint64(hdr[16:24]))),
		Payload:    payload,
	}, nil
}

// Close removes the spill file.
func (s *Spill) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.w.Flush(); err != nil {
		return err
	}
	if err := s.f.Close(); err != nil {
		return err
	}
	if err := os.Remove(s.path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove spill: %w", err)
	}
	return nil
}
