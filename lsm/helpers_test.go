package lsm

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"
)

func testConfig(dir string) Config {
	cfg := DefaultConfig(dir)
	cfg.EnableBackground = false
	cfg.SyncWAL = false
	cfg.MemTableMaxBytes = 1 << 20
	cfg.CompactionInterval = time.Hour
	return cfg
}

func openTestDB(t *testing.T) *DB {
	t.Helper()
	dir := t.TempDir()
	db, err := Open(testConfig(dir))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

type sliceSource struct {
	records []Record
	pos     int
	closed  bool
}

func (s *sliceSource) Next() (Record, error) {
	if s.pos >= len(s.records) {
		return Record{}, io.EOF
	}
	r := s.records[s.pos]
	s.pos++
	return r, nil
}

func (s *sliceSource) Close() error {
	s.closed = true
	return nil
}

type blockingSource struct {
	records []Record
	started chan struct{}
	release chan struct{}
	once    sync.Once
	pos     int
}

func newBlockingSource(records []Record) *blockingSource {
	return &blockingSource{
		records: records,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (s *blockingSource) Next() (Record, error) {
	if s.pos == 0 {
		s.once.Do(func() { close(s.started) })
		<-s.release
	}
	if s.pos >= len(s.records) {
		return Record{}, io.EOF
	}
	r := s.records[s.pos]
	s.pos++
	return r, nil
}

func (s *blockingSource) Close() error { return nil }

func keyString(i int, width int) string {
	return fmt.Sprintf("k-%0*d", width, i)
}

func recordsForRange(start, count int, valuePrefix string) []Record {
	records := make([]Record, 0, count)
	for i := start; i < start+count; i++ {
		records = append(records, Record{
			Key:   []byte(keyString(i, 12)),
			Value: []byte(fmt.Sprintf("%s-%012d", valuePrefix, i)),
		})
	}
	return records
}

func ingestSlice(t *testing.T, db *DB, id string, records []Record) IngestResult {
	t.Helper()
	result, err := db.IngestOrderedSource(context.Background(), &sliceSource{records: records}, IngestOptions{ID: id})
	if err != nil {
		t.Fatalf("IngestOrderedSource(%s): %v", id, err)
	}
	return result
}

func reopenTestDB(t *testing.T, db *DB) *DB {
	t.Helper()
	dir := db.dir
	if err := db.Close(); err != nil {
		t.Fatalf("Close before reopen: %v", err)
	}
	reopened, err := Open(testConfig(dir))
	if err != nil {
		t.Fatalf("reopen Open: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	return reopened
}
