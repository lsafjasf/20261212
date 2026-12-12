package counterstore

import (
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Baseline is the write-throughput reference: the same framed append path without
// fragment metadata, cumulative maps, rotation, or compaction.
type Baseline struct {
	path   string
	file   *os.File
	mu     sync.Mutex
	seq    uint64
	totals map[string]int64
}

func NewBaseline(dir string) (*Baseline, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "baseline.wal")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &Baseline{path: path, file: file, totals: make(map[string]int64)}, nil
}

func (baseline *Baseline) Add(key string, delta int64) error {
	baseline.mu.Lock()
	defer baseline.mu.Unlock()
	baseline.seq++
	frame := encodeRecord(Record{Seq: baseline.seq, Key: key, Delta: delta})
	written, err := baseline.file.Write(frame)
	if err != nil {
		return err
	}
	if written != len(frame) {
		return io.ErrShortWrite
	}
	baseline.totals[key] += delta
	return nil
}

func (baseline *Baseline) MergeAll() map[string]int64 {
	baseline.mu.Lock()
	defer baseline.mu.Unlock()
	result := make(map[string]int64, len(baseline.totals))
	for key, value := range baseline.totals {
		result[key] = value
	}
	return result
}

func (baseline *Baseline) Close() error {
	baseline.mu.Lock()
	defer baseline.mu.Unlock()
	if baseline.file == nil {
		return nil
	}
	_ = baseline.file.Sync()
	err := baseline.file.Close()
	baseline.file = nil
	return err
}
