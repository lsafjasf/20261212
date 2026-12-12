package lsm

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type Engine struct {
	opts Options

	mu     sync.RWMutex
	closed bool
	mem    *memtable
	wal    *writeAheadLog
	levels [][]*sstable
	seq    uint64
	nextID uint64
	track  *prefixStats

	live        map[string]int64
	activeBytes int64

	compactions           uint64
	compactionInputBytes  uint64
	compactionOutputBytes uint64
	compactionDuration    time.Duration
	tempPeakBytes         int64
	tempPeakRatio         float64
	maxFilesObserved      int
}

func Open(opts Options) (*Engine, error) {
	if err := opts.normalize(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(opts.Dir, 0o750); err != nil {
		return nil, err
	}
	e := &Engine{
		opts:   opts,
		mem:    newMemtable(),
		levels: [][]*sstable{{}},
		track:  newPrefixStats(opts.PrefixBytes),
		live:   make(map[string]int64),
		nextID: 1,
	}
	if err := e.loadSSTs(); err != nil {
		return nil, err
	}
	wal, err := openWAL(opts.Dir, opts.SyncWrites)
	if err != nil {
		return nil, err
	}
	e.wal = wal
	if err := wal.replay(e.applyRecovered); err != nil {
		wal.close()
		return nil, err
	}
	e.observeFilesLocked()
	return e, nil
}

func (e *Engine) loadSSTs() error {
	entries, err := os.ReadDir(e.opts.Dir)
	if err != nil {
		return err
	}
	var latest = make(map[string]Entry)
	for _, dirEntry := range entries {
		name := dirEntry.Name()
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
			return fmt.Errorf("bad SST filename %q: %w", name, err)
		}
		table, err := readSST(filepath.Join(e.opts.Dir, name), level)
		if err != nil {
			return err
		}
		if id >= e.nextID {
			e.nextID = id + 1
		}
		e.ensureLevelLocked(level)
		e.levels[level] = append(e.levels[level], table)
		for _, entry := range table.Entries {
			if entry.Seq > e.seq {
				e.seq = entry.Seq
			}
			prev, ok := latest[string(entry.Key)]
			if !ok || entry.Seq > prev.Seq {
				latest[string(entry.Key)] = entry
			}
		}
	}
	for _, entry := range latest {
		e.updateLiveLocked(entry)
	}
	return nil
}

func (e *Engine) applyRecovered(entry Entry) error {
	if entry.Seq > e.seq {
		e.seq = entry.Seq
	}
	e.mem.put(entry)
	e.updateLiveLocked(entry)
	e.track.observe(entry.Key)
	return nil
}

func (e *Engine) Put(key, value []byte) error {
	if len(key) == 0 {
		return errors.New("lsm: empty key")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrClosed
	}
	e.seq++
	entry := Entry{Key: key, Value: value, Seq: e.seq, Kind: KindPut}
	if err := e.wal.append(entry); err != nil {
		return err
	}
	e.mem.put(entry)
	e.updateLiveLocked(entry)
	e.track.observe(key)
	return e.afterWriteLocked()
}

func (e *Engine) Delete(key []byte) error {
	if len(key) == 0 {
		return errors.New("lsm: empty key")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrClosed
	}
	e.seq++
	entry := Entry{Key: key, Seq: e.seq, Kind: KindDelete}
	if err := e.wal.append(entry); err != nil {
		return err
	}
	e.mem.put(entry)
	e.updateLiveLocked(entry)
	e.track.observe(key)
	return e.afterWriteLocked()
}

func (e *Engine) afterWriteLocked() error {
	if e.mem.bytes < e.opts.MemtableBytes {
		return nil
	}
	if err := e.flushLocked(); err != nil {
		return err
	}
	if e.fileCountLocked() > e.opts.MaxFiles {
		_, err := e.compactLocked()
		return err
	}
	return nil
}

func (e *Engine) updateLiveLocked(entry Entry) {
	key := string(entry.Key)
	if old := e.live[key]; old > 0 {
		e.activeBytes -= old
		delete(e.live, key)
	}
	if entry.Kind == KindPut {
		size := int64(len(entry.Key) + len(entry.Value))
		e.live[key] = size
		e.activeBytes += size
	}
	if e.activeBytes < 0 {
		e.activeBytes = 0
	}
}

func (e *Engine) flushLocked() error {
	if len(e.mem.entries) == 0 {
		return nil
	}
	entries := e.mem.sorted()
	basis := e.activeBytes
	if basis < 64<<10 {
		basis = 64 << 10
	}
	// A flush must be able to stage the current memtable as one file even
	// before the logical data set has grown large enough for the percentage
	// budget to dominate. Steady-state accounting remains percentage based.
	floor := int64(e.mem.bytes*2 + 4096)
	budget := newTempBudgetFloor(basis, e.opts.TempSpaceRatio, floor)
	target, err := budget.target(e.opts.TargetFileBytes)
	if err != nil {
		return err
	}
	writer := newSSTWriter(e.opts.Dir, 0, e.nextSSTIDLocked, target, budget, false, e.opts.PrefixBytes)
	for _, entry := range entries {
		if err := writer.add(entry); err != nil {
			writer.abort()
			return err
		}
	}
	files, err := writer.finishAll()
	if err != nil {
		writer.abort()
		return err
	}
	e.recordTempLocked(budget)
	e.levels[0] = append(e.levels[0], files...)
	e.mem = newMemtable()
	e.observeFilesLocked()
	return nil
}

func (e *Engine) Flush() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrClosed
	}
	return e.flushLocked()
}

func (e *Engine) CompactOnce() (CompactionResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return CompactionResult{}, ErrClosed
	}
	if err := e.flushLocked(); err != nil {
		return CompactionResult{}, err
	}
	return e.compactLocked()
}

func (e *Engine) ForceCompact() (CompactionResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return CompactionResult{}, ErrClosed
	}
	if err := e.flushLocked(); err != nil {
		return CompactionResult{}, err
	}
	return e.fullReclaimLocked(e.prefixModeLocked())
}

func (e *Engine) Get(key []byte) ([]byte, bool, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil, false, ErrClosed
	}
	var best Entry
	found := false
	if entry, ok := e.mem.get(key); ok {
		best, found = entry, true
	}
	for _, level := range e.levels {
		for _, table := range level {
			idx := sort.Search(len(table.Entries), func(i int) bool {
				return bytes.Compare(table.Entries[i].Key, key) >= 0
			})
			if idx < len(table.Entries) && bytes.Equal(table.Entries[idx].Key, key) {
				entry := table.Entries[idx]
				if !found || entry.Seq > best.Seq {
					best, found = entry, true
				}
			}
		}
	}
	if !found || best.Kind == KindDelete {
		return nil, false, nil
	}
	return append([]byte(nil), best.Value...), true, nil
}

func (e *Engine) Scan(start, end []byte) ([]Entry, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return nil, ErrClosed
	}
	latest := make(map[string]Entry)
	consider := func(entry Entry) {
		if start != nil && bytes.Compare(entry.Key, start) < 0 {
			return
		}
		if end != nil && bytes.Compare(entry.Key, end) >= 0 {
			return
		}
		prev, ok := latest[string(entry.Key)]
		if !ok || entry.Seq > prev.Seq {
			latest[string(entry.Key)] = entry
		}
	}
	for _, entry := range e.mem.entries {
		consider(entry)
	}
	for _, level := range e.levels {
		for _, table := range level {
			for _, entry := range table.Entries {
				consider(entry)
			}
		}
	}
	out := make([]Entry, 0, len(latest))
	for _, entry := range latest {
		if entry.Kind == KindPut {
			out = append(out, cloneEntry(entry))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out, nil
}

func (e *Engine) Stats() Stats {
	e.mu.RLock()
	defer e.mu.RUnlock()
	stats := Stats{
		Seq:                   e.seq,
		LogicalBytes:          e.activeBytes,
		DistinctPrefixes:      e.track.distinct(),
		AverageKeyBytes:       e.track.averageKeyBytes(),
		PrefixReclaim:         e.prefixModeLocked(),
		TempPeakBytes:         e.tempPeakBytes,
		TempPeakRatio:         e.tempPeakRatio,
		MaxFilesObserved:      e.maxFilesObserved,
		Compactions:           e.compactions,
		CompactionInputBytes:  e.compactionInputBytes,
		CompactionOutputBytes: e.compactionOutputBytes,
		CompactionDuration:    e.compactionDuration,
		FilesByLevel:          make([]int, len(e.levels)),
	}
	for level, files := range e.levels {
		stats.FilesByLevel[level] = len(files)
		stats.Files += len(files)
		for _, table := range files {
			stats.PhysicalBytes += table.Size
		}
	}
	if e.activeBytes > 0 {
		stats.SpaceAmplification = float64(stats.PhysicalBytes) / float64(e.activeBytes)
	}
	return stats
}

func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	e.closed = true
	return e.wal.close()
}

func (e *Engine) prefixModeLocked() bool {
	switch e.opts.Mode {
	case ModePrefixReclaim:
		return true
	case ModeNormal:
		return false
	default:
		return e.track.highCardinality(e.opts.HighCardinalityPrefixes, e.opts.ShortKeyBytes)
	}
}

func (e *Engine) ensureLevelLocked(level int) {
	for len(e.levels) <= level {
		e.levels = append(e.levels, nil)
	}
}

func (e *Engine) nextSSTIDLocked() uint64 {
	id := e.nextID
	e.nextID++
	return id
}

func (e *Engine) fileCountLocked() int {
	total := 0
	for _, level := range e.levels {
		total += len(level)
	}
	return total
}

func (e *Engine) allFilesLocked() []*sstable {
	out := make([]*sstable, 0, e.fileCountLocked())
	for _, level := range e.levels {
		out = append(out, level...)
	}
	return out
}

func (e *Engine) observeFilesLocked() {
	if n := e.fileCountLocked(); n > e.maxFilesObserved {
		e.maxFilesObserved = n
	}
}

func (e *Engine) recordTempLocked(budget *tempBudget) {
	if budget.peak > e.tempPeakBytes {
		e.tempPeakBytes = budget.peak
	}
	if e.activeBytes < 1<<20 {
		return
	}
	if ratio := budget.ratio(); ratio > e.tempPeakRatio {
		e.tempPeakRatio = ratio
	}
}
