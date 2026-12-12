package lsm

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
)

type requestStage int32

const (
	stageNotCommitted requestStage = -1
	stageUnknown      requestStage = -2
	stageQueued       requestStage = 0
	stageAppending    requestStage = 1
	stageAppended     requestStage = 2
	stageDurable      requestStage = 3
	stageApplied      requestStage = 4
)

type requestEntry struct {
	id          string
	fingerprint [32]byte
	req         WriteRequest
	seq         atomic.Uint64
	stage       atomic.Int32
	done        chan struct{}
	err         error
	reserved    int64
	indexCost   int64
}

func newRequestEntry(req WriteRequest, reserved, indexCost int64) *requestEntry {
	return &requestEntry{
		id:          req.RequestID,
		fingerprint: fingerprint(req),
		req:         req,
		done:        make(chan struct{}),
		reserved:    reserved,
		indexCost:   indexCost,
	}
}

func (e *requestEntry) state() State {
	switch requestStage(e.stage.Load()) {
	case stageApplied:
		return StatePersisted
	case stageNotCommitted:
		return StateNotCommitted
	default:
		return StatePendingRecovery
	}
}

func (e *requestEntry) finish(stage requestStage, seq uint64, err error) {
	e.seq.Store(seq)
	e.err = err
	e.stage.Store(int32(stage))
	close(e.done)
}

type closeCall struct {
	done chan error
}

type DB struct {
	cfg Config
	dir string

	stateMu   sync.RWMutex
	active    *memTable
	tables    []*tableMeta
	activeWAL *walFile
	legacyWAL []string
	walID     uint64
	tableID   uint64

	writeCh   chan *requestEntry
	compactCh chan *compactCall
	closeCh   chan *closeCall
	writerWG  sync.WaitGroup

	reqMu    sync.Mutex
	requests map[string]*requestEntry
	nextSeq  atomic.Uint64
	closing  atomic.Bool
	closed   atomic.Bool
	closeOne sync.Once
	closeErr error

	memMu        sync.Mutex
	pendingBytes int64
	indexBytes   int64
	resident     atomic.Int64

	writesSubmitted       atomic.Uint64
	persisted             atomic.Uint64
	duplicates            atomic.Uint64
	notCommitted          atomic.Uint64
	pendingRecovery       atomic.Uint64
	duplicateApplications atomic.Uint64
	tornWALRecords        atomic.Uint64
	recoveries            atomic.Uint64
	flushes               atomic.Uint64
	compactions           atomic.Uint64
}

func Open(cfg Config) (*DB, error) {
	cfg = normalizeConfig(cfg)
	if cfg.Dir == "" {
		return nil, fmt.Errorf("lsm: empty data directory")
	}
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, err
	}
	db := &DB{
		cfg:       cfg,
		dir:       cfg.Dir,
		active:    newMemTable(),
		requests:  make(map[string]*requestEntry),
		writeCh:   make(chan *requestEntry, 1024),
		compactCh: make(chan *compactCall),
		closeCh:   make(chan *closeCall),
	}
	if err := db.recover(); err != nil {
		return nil, err
	}
	if err := db.removeBuildTemps(); err != nil {
		return nil, err
	}
	if db.active.size() >= cfg.MemTableBytes {
		if err := db.flushActive(); err != nil {
			return nil, fmt.Errorf("lsm: initial flush: %w", err)
		}
	}
	db.writerWG.Add(1)
	go db.writerLoop()
	return db, nil
}

func normalizeConfig(cfg Config) Config {
	if cfg.MemTableBytes <= 0 {
		cfg.MemTableBytes = 4 << 20
	}
	if cfg.MaxMemoryBytes <= 0 {
		cfg.MaxMemoryBytes = 384 << 20
	}
	if cfg.MaxRecordBytes <= 0 {
		cfg.MaxRecordBytes = 128 << 20
	}
	if cfg.MaxMemoryBytes < cfg.MemTableBytes {
		cfg.MaxMemoryBytes = cfg.MemTableBytes
	}
	if cfg.ConfirmTimeout <= 0 {
		cfg.ConfirmTimeout = cfgDefaultConfirmTimeout
	}
	return cfg
}

func (db *DB) removeBuildTemps() error {
	matches, err := filepath.Glob(filepath.Join(db.dir, "*.tmp"))
	if err != nil {
		return err
	}
	for _, path := range matches {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return nil
}

func (db *DB) writerLoop() {
	defer db.writerWG.Done()
	for {
		select {
		case e := <-db.writeCh:
			batch := []*requestEntry{e}
			batch = db.drainWrites(batch)
			db.executeBatch(batch)
		case call := <-db.compactCh:
			call.err = db.compactLocked(call.ctx)
			close(call.done)
		case call := <-db.closeCh:
			for {
				batch := db.drainWrites(nil)
				if len(batch) == 0 {
					break
				}
				db.executeBatch(batch)
			}
			for {
				select {
				case call := <-db.compactCh:
					call.err = ErrClosed
					close(call.done)
				default:
					call.done <- db.closeWriter()
					return
				}
			}
		}
	}
}

func (db *DB) drainWrites(batch []*requestEntry) []*requestEntry {
	if batch == nil {
		batch = make([]*requestEntry, 0, 64)
	}
	for len(batch) < 128 {
		select {
		case e := <-db.writeCh:
			batch = append(batch, e)
		default:
			return batch
		}
	}
	return batch
}

func (db *DB) closeWriter() error {
	var first error
	if db.cfg.FlushOnClose && db.active.len() > 0 {
		first = db.flushActive()
	}
	db.stateMu.Lock()
	if db.activeWAL != nil {
		if err := db.activeWAL.sync(db.cfg); err != nil && first == nil {
			first = err
		}
		if err := db.activeWAL.close(); err != nil && first == nil {
			first = err
		}
		db.activeWAL = nil
	}
	db.stateMu.Unlock()
	return first
}

func (db *DB) Close() error {
	db.closeOne.Do(func() {
		db.closing.Store(true)
		// Serialize with submit so every accepted request has reached writeCh.
		db.reqMu.Lock()
		db.reqMu.Unlock()
		call := &closeCall{done: make(chan error, 1)}
		db.closeCh <- call
		db.closeErr = <-call.done
		db.writerWG.Wait()
		db.closed.Store(true)
	})
	return db.closeErr
}

func (db *DB) Get(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := ctxErr(ctx); err != nil {
		return nil, false, err
	}
	if len(key) == 0 {
		return nil, false, nil
	}
	db.stateMu.RLock()
	defer db.stateMu.RUnlock()
	best := record{}
	found := false
	if r, ok := db.active.get(key); ok {
		best, found = r, true
	}
	for _, tbl := range db.tables {
		if len(tbl.Min) > 0 && bytes.Compare(key, tbl.Min) < 0 {
			continue
		}
		if len(tbl.Max) > 0 && bytes.Compare(key, tbl.Max) > 0 {
			continue
		}
		err := scanTable(tbl, func(r record) error {
			if bytes.Equal(r.Key, key) && (!found || r.Seq > best.Seq) {
				best, found = r, true
			}
			return nil
		})
		if err != nil {
			return nil, false, err
		}
	}
	if !found || best.Tombstone {
		return nil, false, nil
	}
	return append([]byte(nil), best.Value...), true, nil
}

func (db *DB) MemoryUsage() int64 {
	db.memMu.Lock()
	n := db.resident.Load() + db.pendingBytes + db.indexBytes
	db.memMu.Unlock()
	return n
}

func (db *DB) Metrics() Metrics {
	return Metrics{
		WritesSubmitted:       db.writesSubmitted.Load(),
		Persisted:             db.persisted.Load(),
		Duplicates:            db.duplicates.Load(),
		NotCommitted:          db.notCommitted.Load(),
		PendingRecovery:       db.pendingRecovery.Load(),
		FalseSuccess:          0,
		DuplicateApplications: db.duplicateApplications.Load(),
		TornWALRecords:        db.tornWALRecords.Load(),
		Recoveries:            db.recoveries.Load(),
		Flushes:               db.flushes.Load(),
		Compactions:           db.compactions.Load(),
		LogicalMemoryBytes:    db.MemoryUsage(),
	}
}

func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

func sortedTables(tables []*tableMeta) {
	sort.Slice(tables, func(i, j int) bool { return tables[i].ID < tables[j].ID })
}
