package lsm

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// flushJob is one frozen memtable generation awaiting (or undergoing) flush.
type flushJob struct {
	id      uint64
	mem     *memTable
	wal     *walSegment
	walPath string
	done    chan struct{}
	err     error
	once    sync.Once
}

func (j *flushJob) signal() {
	j.once.Do(func() { close(j.done) })
}

// Engine is a single-process LSM with MVCC snapshots and online consistent
// backups. The commit lock serialises sequence allocation and WAL/memtable
// updates; long merges and exports run without it over immutable generations.
type Engine struct {
	opts Options

	mu     sync.RWMutex
	closed bool
	seq    uint64
	nextID uint64

	mem    *memTable
	wal    *walSegment
	frozen []*flushJob

	levels [][]*SSTable

	// live tracks the latest committed state per key for stats/space helpers.
	live         map[string]int64
	logicalBytes int64

	flushWake chan struct{}
	flushStop chan struct{}
	flushWG   sync.WaitGroup

	compactMu sync.Mutex

	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup

	compactions           uint64
	compactionInputBytes  uint64
	compactionOutputBytes uint64
	compactionDuration    time.Duration
	flushes               uint64
	backupCount           uint64
	bgErrors              uint64
	lastBGError           string
}

// Open opens or creates an engine directory and replays all durable state.
func Open(opts Options) (*Engine, error) {
	if err := opts.normalize(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(opts.Dir, 0o750); err != nil {
		return nil, err
	}
	e := &Engine{
		opts:      opts,
		levels:    [][]*SSTable{{}},
		live:      make(map[string]int64),
		flushWake: make(chan struct{}, 1),
		flushStop: make(chan struct{}),
	}
	if err := e.loadTables(); err != nil {
		return nil, err
	}
	if err := e.recoverWALs(); err != nil {
		return nil, err
	}
	if err := e.rebuildLive(); err != nil {
		return nil, err
	}

	id := e.allocIDLocked()
	wal, err := openWALSegment(walPath(opts.Dir, id), opts.SyncWrites)
	if err != nil {
		return nil, err
	}
	e.wal = wal
	e.mem = newMemTable()

	e.flushWG.Add(1)
	go e.flushLoop()

	if opts.CompactionInterval > 0 {
		ctx, cancel := context.WithCancel(context.Background())
		e.bgCancel = cancel
		e.bgWG.Add(1)
		go e.backgroundCompaction(ctx)
	}
	return e, nil
}

func (e *Engine) allocIDLocked() uint64 {
	id := e.nextID
	e.nextID++
	return id
}

// loadTables discovers SSTs, validates their indexes and registers them.
func (e *Engine) loadTables() error {
	entries, err := os.ReadDir(e.opts.Dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasSuffix(name, ".tmp") {
			_ = os.Remove(filepath.Join(e.opts.Dir, name))
			continue
		}
		if !strings.HasSuffix(name, ".sst") {
			continue
		}
		var level int
		var id uint64
		if _, err := fmt.Sscanf(name, sstFilePattern, &level, &id); err != nil {
			return fmt.Errorf("lsm: bad SST filename %q: %w", name, err)
		}
		table, err := openSSTable(filepath.Join(e.opts.Dir, name), uint64(level), id)
		if err != nil {
			return err
		}
		e.ensureLevelLocked(level)
		e.levels[level] = append(e.levels[level], table)
		if id >= e.nextID {
			e.nextID = id + 1
		}
	}
	return nil
}

// recoverWALs replays every WAL generation left by a crash, flushes it into an
// L0 SST and removes the segment. Torn tails are ignored by replayWAL.
func (e *Engine) recoverWALs() error {
	entries, err := os.ReadDir(e.opts.Dir)
	if err != nil {
		return err
	}
	var segments []uint64
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, "wal-") || !strings.HasSuffix(name, ".log") {
			continue
		}
		var id uint64
		if _, err := fmt.Sscanf(name, "wal-%09d.log", &id); err != nil {
			continue
		}
		segments = append(segments, id)
	}
	sort.Slice(segments, func(i, j int) bool { return segments[i] < segments[j] })

	for _, id := range segments {
		path := walPath(e.opts.Dir, id)
		mem := newMemTable()
		var maxSeq uint64
		apply := func(entry Entry) error {
			mem.add(entry)
			if entry.Seq > maxSeq {
				maxSeq = entry.Seq
			}
			if entry.Seq > e.seq {
				e.seq = entry.Seq
			}
			return nil
		}
		if err := replayWAL(path, apply); err != nil {
			return err
		}
		if mem.lenKeys() > 0 {
			tables, err := e.writeMemToSSTs(mem, 0)
			if err != nil {
				return err
			}
			e.levels[0] = append(e.levels[0], tables...)
			e.flushes++
		}
		removeWAL(path)
	}
	return nil
}

// rebuildLive performs one winner pass over all tables at the infinite
// sequence horizon to restore the live accounting and the persisted sequence
// high-water mark after open. Every block is read and CRC checked.
func (e *Engine) rebuildLive() error {
	var sources []entrySource
	for _, level := range e.levels {
		for _, table := range level {
			source, err := table.source()
			if err != nil {
				return err
			}
			sources = append(sources, source)
		}
	}
	if len(sources) == 0 {
		return nil
	}
	iterator, err := newWinnerIterator(sources, math.MaxUint64)
	if err != nil {
		return err
	}
	defer iterator.Close()
	e.live = make(map[string]int64)
	e.logicalBytes = 0
	for iterator.Next() {
		winner := iterator.Winner()
		if winner.seq > e.seq {
			e.seq = winner.seq
		}
		if winner.alive {
			size := int64(len(winner.key) + len(winner.value))
			e.live[string(winner.key)] = size
			e.logicalBytes += size
		}
	}
	return iterator.Err()
}

func (e *Engine) ensureLevelLocked(level int) {
	for len(e.levels) <= level {
		e.levels = append(e.levels, nil)
	}
}

func (e *Engine) writeMemToSSTs(mem *memTable, level int) ([]*SSTable, error) {
	entries := mem.sortedEntries()
	set, err := newSSTSet(e.opts.Dir, level, e.opts.BlockBytes, e.opts.TargetFileBytes, e.allocIDForFlush)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if err := set.add(entry); err != nil {
			set.abort()
			return nil, err
		}
	}
	return set.finish()
}

// allocIDForFlush is safe to call from the flush worker without the commit
// lock because ID allocation is mutex-protected independently.
func (e *Engine) allocIDForFlush() uint64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.allocIDLocked()
}
