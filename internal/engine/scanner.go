package engine

import (
	"context"
	"errors"
	"sync"

	"fallbackread/internal/storage"
)

// DefaultScanChunk is the maximum bytes a single scan step reads.
const DefaultScanChunk = int64(1 << 20) // 1 MiB, always BlockSize aligned

// ScanOptions describes one batch scan job.
type ScanOptions struct {
	Offset int64
	Length int64
	Chunk  int64
}

// ScanResult is the data returned for one scan step.
type ScanResult struct {
	Offset int64
	Data   []byte
}

// Scanner is a single-use, cursor-driven batch scan. The cursor only moves
// forward after a successful physical read, and an unsupported alignment is
// detected from metadata before any I/O, so the fallback retry never reads
// the same bytes twice.
type Scanner struct {
	engine *Engine
	ctx    context.Context

	mu     sync.Mutex
	cursor int64
	end    int64
	chunk  int64

	FallbackSwitched bool
	UnsupportedHits  int
}

// NewScan validates the requested range and registers a background scanner.
func (e *Engine) NewScan(ctx context.Context, opts ScanOptions) (*Scanner, error) {
	if opts.Chunk <= 0 {
		opts.Chunk = DefaultScanChunk
	}
	opts.Chunk = (opts.Chunk / storage.BlockSize) * storage.BlockSize
	if opts.Chunk <= 0 {
		opts.Chunk = storage.BlockSize
	}
	if opts.Offset < 0 || opts.Length <= 0 || opts.Offset+opts.Length > e.table.Size() {
		return nil, storage.ErrOutOfRange
	}
	return &Scanner{
		engine: e,
		ctx:    ctx,
		cursor: opts.Offset,
		end:    opts.Offset + opts.Length,
		chunk:  opts.Chunk,
	}, nil
}

// Next reads the next chunk. ScanEOF signals a completed scan.
func (s *Scanner) Next() (ScanResult, error) {
	release, err := s.engine.scheduler.AcquireScan(s.ctx)
	if err != nil {
		return ScanResult{}, err
	}
	defer release()

	s.mu.Lock()
	if s.cursor >= s.end {
		s.mu.Unlock()
		return ScanResult{}, errEOF
	}
	off := s.cursor
	length := s.chunk
	if remaining := s.end - off; remaining < length {
		length = remaining
	}
	s.mu.Unlock()

	data, err := s.readChunk(off, length)
	if err != nil {
		return ScanResult{}, err
	}

	s.mu.Lock()
	if s.cursor != off {
		s.engine.counters.duplicateRereads.Add(1)
		s.mu.Unlock()
		return ScanResult{}, errors.New("engine: scan range already consumed")
	}
	s.cursor = off + length
	s.mu.Unlock()

	s.engine.counters.scanReads.Add(1)
	return ScanResult{Offset: off, Data: data}, nil
}

// readChunk first tries the aligned fast path. On the first unsupported
// alignment it publishes the direct fallback mode, then retries the exact
// same range exactly once via the direct path.
func (s *Scanner) readChunk(off, length int64) (data []byte, err error) {
	if s.engine.Mode() == ModeAligned && s.engine.table.RangeAligned(off, length) {
		data, err = s.engine.fastRead(s.ctx, off, length)
		if err == nil {
			return data, nil
		}
		if err != storage.ErrUnsupportedAlignment {
			return nil, err
		}
	} else if s.engine.Mode() == ModeAligned {
		err = storage.ErrUnsupportedAlignment
	}

	if err == storage.ErrUnsupportedAlignment {
		s.UnsupportedHits++
		s.engine.counters.unsupported.Add(1)
		if switchErr := s.engine.SetMode(ModeDirect); switchErr != nil {
			return nil, switchErr
		}
		s.FallbackSwitched = true
		data, err = s.engine.directRead(s.ctx, off, length)
		return data, err
	}

	// Already in direct mode: all extents, including legacy ones, are valid.
	data, err = s.engine.directRead(s.ctx, off, length)
	return data, err
}

// Progress reports the cursor and final offset under lock.
func (s *Scanner) Progress() (cursor, end int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cursor, s.end
}
