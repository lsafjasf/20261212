package lsm

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

// DB is an online LSM with externally ordered segment ingestion.
type DB struct {
	cfg  Config
	dir  string
	data ManifestData

	commitMu sync.Mutex
	writeMu  sync.Mutex
	flushMu  sync.Mutex
	memMu    sync.RWMutex

	active    *MemTable
	immutable []*MemTable
	wal       *WAL

	current    atomic.Pointer[Version]
	seq        atomic.Uint64
	segmentID  atomic.Uint64
	memtableID atomic.Uint64

	readerMu sync.Mutex
	readers  map[uint64]*SegmentReader

	readGate sync.RWMutex

	ingestMu     sync.Mutex
	compactionMu sync.Mutex

	stop chan struct{}
	wake chan struct{}
	bgWg sync.WaitGroup

	closed atomic.Bool

	ingestAttempts  atomic.Uint64
	ingestCommitted atomic.Uint64
	ingestReused    atomic.Uint64
	flushCount      atomic.Uint64
	compactCount    atomic.Uint64

	stagingMu sync.RWMutex
	staging   map[string]struct{}
}

// Open opens or recovers a database in dir.
func Open(cfg Config) (*DB, error) {
	if cfg.Dir == "" {
		return nil, fmt.Errorf("lsm: Config.Dir is required")
	}
	if cfg.IndexInterval <= 0 {
		cfg.IndexInterval = 32
	}
	if cfg.MemTableMaxBytes <= 0 {
		cfg.MemTableMaxBytes = 16 << 20
	}
	if cfg.CompactionInterval <= 0 {
		cfg.CompactionInterval = 250 * time.Millisecond
	}
	if cfg.CompactSegments <= 0 {
		cfg.CompactSegments = 8
	}
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	data, err := LoadManifest(cfg.Dir)
	if err != nil {
		return nil, err
	}
	db := &DB{
		cfg:     cfg,
		dir:     cfg.Dir,
		data:    data,
		readers: make(map[uint64]*SegmentReader),
		stop:    make(chan struct{}),
		wake:    make(chan struct{}, 1),
		staging: make(map[string]struct{}),
	}
	db.segmentID.Store(data.NextSegmentID)
	db.memtableID.Store(data.NextMemTableID)
	db.current.Store(NewVersion(data.Version, data.Segments))

	if err := db.cleanupUncommittedFiles(); err != nil {
		return nil, err
	}

	maxSeq := uint64(0)
	for i := range data.Segments {
		if data.Segments[i].MaxSeq > maxSeq {
			maxSeq = data.Segments[i].MaxSeq
		}
	}
	recovery := NewMemTable(0, "")
	wals, err := listWALFiles(cfg.Dir)
	if err != nil {
		return nil, err
	}
	for _, path := range wals {
		var walMax uint64
		err := ReplayWAL(path, func(e Entry) error {
			if e.Seq > walMax {
				walMax = e.Seq
			}
			recovery.Put(e)
			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("replay %s: %w", path, err)
		}
		if walMax > maxSeq {
			maxSeq = walMax
		}
	}
	db.seq.Store(maxSeq)

	if recovery.Len() > 0 {
		if err := db.flushMemTable(recovery); err != nil {
			return nil, fmt.Errorf("recovery flush: %w", err)
		}
	}
	for _, path := range wals {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return nil, err
		}
	}
	_ = fsyncDir(cfg.Dir)

	mtID := db.memtableID.Add(1)
	walPath := filepath.Join(cfg.Dir, fmt.Sprintf("wal-%012d-%d.log", mtID, time.Now().UnixNano()))
	wal, err := CreateWAL(walPath, cfg.SyncWAL)
	if err != nil {
		return nil, err
	}
	db.wal = wal
	db.active = NewMemTable(mtID, walPath)

	if cfg.EnableBackground {
		db.bgWg.Add(1)
		go db.backgroundLoop()
	}
	return db, nil
}

func (db *DB) cleanupUncommittedFiles() error {
	entries, err := os.ReadDir(db.dir)
	if err != nil {
		return err
	}
	live := make(map[string]struct{}, len(db.data.Segments))
	for _, meta := range db.data.Segments {
		live[meta.FileName] = struct{}{}
	}
	for _, entry := range entries {
		name := entry.Name()
		path := filepath.Join(db.dir, name)
		if entry.IsDir() {
			continue
		}
		if filepath.Ext(name) == ".tmp" {
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				return err
			}
			continue
		}
		if filepath.Ext(name) == ".seg" {
			if _, ok := live[name]; !ok {
				if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
					return err
				}
			}
		}
	}
	return nil
}

// Put writes one visible value.
func (db *DB) Put(key, value []byte) error {
	return db.commitWrite(Entry{Key: append([]byte(nil), key...), Value: append([]byte(nil), value...)})
}

// Delete writes a tombstone.
func (db *DB) Delete(key []byte) error {
	return db.commitWrite(Entry{Key: append([]byte(nil), key...), Tombstone: true})
}

func (db *DB) commitWrite(e Entry) error {
	if db.closed.Load() {
		return ErrClosed
	}
	e.Seq = db.seq.Add(1)
	db.writeMu.Lock()
	err := db.wal.Append(e)
	if err != nil {
		db.writeMu.Unlock()
		return err
	}
	db.active.Put(e)
	rotated := false
	if db.active.Bytes() >= db.cfg.MemTableMaxBytes {
		if ok, rotErr := db.rotateActiveLocked(); rotErr == nil {
			rotated = ok
		}
	}
	db.writeMu.Unlock()
	if rotated {
		db.signalBackground()
	}
	return nil
}

func (db *DB) rotateActiveLocked() (bool, error) {
	old := db.active
	oldWAL := db.wal
	mtID := db.memtableID.Add(1)
	walPath := filepath.Join(db.dir, fmt.Sprintf("wal-%012d-%d.log", mtID, time.Now().UnixNano()))
	newWAL, err := CreateWAL(walPath, db.cfg.SyncWAL)
	if err != nil {
		return false, err
	}
	if oldWAL != nil {
		_ = oldWAL.Close()
	}
	db.memMu.Lock()
	db.immutable = append(db.immutable, old)
	db.memMu.Unlock()
	db.wal = newWAL
	db.active = NewMemTable(mtID, walPath)
	return true, nil
}

func (db *DB) signalBackground() {
	select {
	case db.wake <- struct{}{}:
	default:
	}
}

// Get returns the newest visible value after sequence arbitration.
func (db *DB) Get(key []byte) ([]byte, bool, error) {
	if db.closed.Load() {
		return nil, false, ErrClosed
	}
	db.readGate.RLock()
	defer db.readGate.RUnlock()

	var best Entry
	haveBest := false
	consider := func(e Entry) {
		if !haveBest || e.Seq > best.Seq {
			best = e.clone()
			haveBest = true
		}
	}

	db.memMu.RLock()
	active := db.active
	immutable := append([]*MemTable(nil), db.immutable...)
	db.memMu.RUnlock()
	if e, ok := active.Get(key); ok {
		consider(e)
	}
	for _, mt := range immutable {
		if e, ok := mt.Get(key); ok {
			consider(e)
		}
	}

	version := db.current.Load()
	for _, meta := range version.Segments() {
		if !keyInRange(meta, key) {
			continue
		}
		reader, err := db.cachedReader(meta)
		if err != nil {
			return nil, false, err
		}
		e, ok, err := reader.Get(key)
		if err != nil {
			return nil, false, err
		}
		if ok {
			consider(e)
		}
	}
	if !haveBest || best.Tombstone {
		return nil, false, nil
	}
	return append([]byte(nil), best.Value...), true, nil
}

func keyInRange(meta *SegmentMeta, key []byte) bool {
	if len(meta.MinKey) > 0 && compareBytes(key, meta.MinKey) < 0 {
		return false
	}
	if len(meta.MaxKey) > 0 && compareBytes(key, meta.MaxKey) > 0 {
		return false
	}
	return true
}

func compareBytes(a, b []byte) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			if a[i] < b[i] {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	default:
		return 0
	}
}

func (db *DB) cachedReader(meta *SegmentMeta) (*SegmentReader, error) {
	db.readerMu.Lock()
	defer db.readerMu.Unlock()
	if r, ok := db.readers[meta.ID]; ok {
		return r, nil
	}
	r, err := OpenSegment(meta.Path(db.dir), *meta)
	if err != nil {
		return nil, err
	}
	db.readers[meta.ID] = r
	return r, nil
}

// ScanLatest streams one latest live entry per key across the current version.
func (db *DB) ScanLatest(visit func(Entry) error) error {
	if db.closed.Load() {
		return ErrClosed
	}
	db.readGate.RLock()
	defer db.readGate.RUnlock()

	iterators := make([]EntryIterator, 0)
	db.memMu.RLock()
	active := db.active
	immutable := append([]*MemTable(nil), db.immutable...)
	db.memMu.RUnlock()
	iterators = append(iterators, newSliceIterator(active.SortedEntries()))
	for _, mt := range immutable {
		iterators = append(iterators, newSliceIterator(mt.SortedEntries()))
	}

	readers := make([]*SegmentReader, 0)
	version := db.current.Load()
	for _, meta := range version.Segments() {
		r, err := OpenSegment(meta.Path(db.dir), *meta)
		if err != nil {
			for _, opened := range readers {
				_ = opened.Close()
			}
			return err
		}
		readers = append(readers, r)
		iterators = append(iterators, r.Iterator())
	}
	latest, err := NewLatestIterator(iterators...)
	if err != nil {
		for _, r := range readers {
			_ = r.Close()
		}
		return err
	}
	defer func() {
		_ = latest.Close()
		for _, r := range readers {
			_ = r.Close()
		}
	}()
	for {
		e, ok, err := latest.Next()
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		if e.Tombstone {
			continue
		}
		if err := visit(e); err != nil {
			return err
		}
	}
}

// CurrentSeq returns the latest allocated global sequence.
func (db *DB) CurrentSeq() uint64 { return db.seq.Load() }

// Metrics returns current engine counters and live bytes.
func (db *DB) Metrics() Metrics {
	version := db.current.Load()
	var liveBytes int64
	for _, meta := range version.Segments() {
		liveBytes += meta.Size
	}
	return Metrics{
		Sequence:        db.seq.Load(),
		Segments:        len(version.Segments()),
		LiveBytes:       liveBytes,
		IngestAttempts:  db.ingestAttempts.Load(),
		IngestCommitted: db.ingestCommitted.Load(),
		IngestReused:    db.ingestReused.Load(),
		FlushCount:      db.flushCount.Load(),
		CompactionCount: db.compactCount.Load(),
		TempExtraBytes:  db.TempSpace().ExtraBytes,
	}
}

// Close stops background work, flushes the active memtable and releases files.
func (db *DB) Close() error {
	if !db.closed.CompareAndSwap(false, true) {
		return ErrClosed
	}
	close(db.stop)
	db.bgWg.Wait()

	if err := db.Flush(); err != nil {
		return err
	}

	db.readGate.Lock()
	db.readerMu.Lock()
	for id, r := range db.readers {
		_ = r.Close()
		delete(db.readers, id)
	}
	db.readerMu.Unlock()
	if db.wal != nil {
		_ = db.wal.Close()
	}
	db.readGate.Unlock()
	return nil
}
