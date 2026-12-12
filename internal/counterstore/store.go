package counterstore

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

type Options struct {
	Dir               string
	SegmentMaxRecords int
	CompactThreshold  int
	MergeRead         bool
	MemoryLimitMB     int
}

func DefaultOptions(dir string) Options {
	return Options{
		Dir:               dir,
		SegmentMaxRecords: 8192,
		CompactThreshold:  8,
		MergeRead:         true,
		MemoryLimitMB:     448,
	}
}

type Stats struct {
	Compactions      int64
	SealedFragments  int
	ActiveRecords    int64
	NextFragmentID   uint64
	CurrentSequence  uint64
	MergeReadEnabled bool
}

type Store struct {
	options Options
	dir     string
	lock    *storeLock

	mu       sync.Mutex
	manifest *Manifest
	totals   map[string]int64

	activeFile        *os.File
	activeID          uint64
	activePath        string
	activeCreatedNano int64
	activeMinSeq      uint64
	activeRecords     int64
	activeBytes       int64

	seq          uint64
	closed       bool
	compactions  int64
	mergeRead    atomic.Bool
	compactRun   atomic.Bool
	compactMutex sync.Mutex
	compactWG    sync.WaitGroup
}

func Open(options Options) (*Store, error) {
	if options.Dir == "" {
		return nil, errors.New("counterstore: directory is required")
	}
	if options.SegmentMaxRecords <= 0 {
		options.SegmentMaxRecords = 8192
	}
	if options.CompactThreshold <= 0 {
		options.CompactThreshold = 8
	}
	if options.MemoryLimitMB <= 0 {
		options.MemoryLimitMB = 448
	}
	if err := os.MkdirAll(options.Dir, 0o755); err != nil {
		return nil, err
	}
	lock, err := acquireStoreLock(options.Dir)
	if err != nil {
		return nil, err
	}
	store := &Store{
		options: options,
		dir:     options.Dir,
		lock:    lock,
		totals:  make(map[string]int64),
	}
	store.mergeRead.Store(options.MergeRead)

	manifest, err := loadManifest(options.Dir)
	if err != nil {
		lock.release()
		return nil, err
	}
	if manifest == nil {
		if err := store.initializeEmpty(); err != nil {
			lock.release()
			return nil, err
		}
		return store, nil
	}

	store.manifest = manifest
	for _, meta := range manifest.Fragments {
		parsed, parseErr := parseSegmentFile(filepath.Join(options.Dir, meta.Path), false)
		if parseErr != nil {
			lock.release()
			return nil, parseErr
		}
		mergeTotals(store.totals, parsed.records)
		store.observeSequence(parsed.header.MaxSeq)
		for _, record := range parsed.records {
			store.observeSequence(record.Seq)
		}
	}

	activeFullPath := filepath.Join(options.Dir, manifest.ActivePath)
	active, err := parseSegmentFile(activeFullPath, true)
	if err != nil {
		lock.release()
		return nil, err
	}
	if active.tornTail {
		if err := truncateSegmentTail(activeFullPath, active.validSize); err != nil {
			lock.release()
			return nil, err
		}
	}
	mergeTotals(store.totals, active.records)
	store.observeSequence(active.header.MaxSeq)
	for _, record := range active.records {
		store.observeSequence(record.Seq)
	}
	activeFile, err := os.OpenFile(activeFullPath, os.O_RDWR, 0o644)
	if err != nil {
		lock.release()
		return nil, err
	}
	if _, err := activeFile.Seek(0, io.SeekEnd); err != nil {
		_ = activeFile.Close()
		lock.release()
		return nil, err
	}
	info, err := activeFile.Stat()
	if err != nil {
		_ = activeFile.Close()
		lock.release()
		return nil, err
	}
	store.activeFile = activeFile
	store.activeID = manifest.ActiveID
	store.activePath = manifest.ActivePath
	store.activeCreatedNano = active.header.CreatedNano
	store.activeMinSeq = active.header.MinSeq
	store.activeRecords = int64(len(active.records))
	store.activeBytes = info.Size()
	store.removeOrphanFilesLocked()
	return store, nil
}

func (store *Store) initializeEmpty() error {
	now := time.Now().UnixNano()
	manifest := &Manifest{
		Version:        1,
		NextFragmentID: 2,
		ActiveID:       1,
		ActivePath:     fragmentFileName(1),
		Fragments:      []FragmentMeta{},
	}
	header := FragmentHeader{
		Kind:        kindRaw,
		Flags:       defaultFlags,
		ID:          1,
		CreatedNano: now,
		MinSeq:      1,
	}
	file, err := createFragmentFile(fragmentPath(store.dir, 1), header)
	if err != nil {
		return err
	}
	store.manifest = manifest
	store.activeFile = file
	store.activeID = 1
	store.activePath = manifest.ActivePath
	store.activeCreatedNano = now
	store.activeMinSeq = 1
	store.activeBytes = fragmentHeaderSize
	return writeManifestAtomic(store.dir, manifest)
}

func (store *Store) observeSequence(sequence uint64) {
	if sequence > store.seq {
		store.seq = sequence
	}
}

func (store *Store) EnableMergeRead() {
	store.mergeRead.Store(true)
}

func (store *Store) MergeReadEnabled() bool {
	return store.mergeRead.Load()
}

func (store *Store) Add(key string, delta int64) error {
	if key == "" {
		return errors.New("counterstore: empty key")
	}
	store.mu.Lock()
	if store.closed {
		store.mu.Unlock()
		return ErrClosed
	}
	rotated, err := store.appendLocked(key, delta)
	store.mu.Unlock()
	if err != nil {
		return err
	}
	if rotated {
		store.maybeCompact()
	}
	return nil
}

func (store *Store) appendLocked(key string, delta int64) (bool, error) {
	store.seq++
	record := Record{Seq: store.seq, Key: key, Delta: delta}
	frame := encodeRecord(record)
	written, err := store.activeFile.Write(frame)
	if err != nil {
		return false, err
	}
	if written != len(frame) {
		return false, fmt.Errorf("counterstore: short write %d/%d", written, len(frame))
	}
	store.activeRecords++
	store.activeBytes += int64(len(frame))
	store.totals[key] += delta
	if store.activeRecords >= int64(store.options.SegmentMaxRecords) {
		if err := store.rotateActiveLocked(); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

func (store *Store) rotateActiveLocked() error {
	oldHeader := FragmentHeader{
		Kind:        kindRaw,
		Flags:       defaultFlags,
		ID:          store.activeID,
		CreatedNano: store.activeCreatedNano,
		MinSeq:      store.activeMinSeq,
		MaxSeq:      store.seq,
		RecordCount: uint64(store.activeRecords),
	}
	if err := rewriteFragmentHeader(store.activeFile, oldHeader); err != nil {
		return err
	}
	if err := store.activeFile.Sync(); err != nil {
		return err
	}
	if err := store.activeFile.Close(); err != nil {
		return err
	}
	meta := FragmentMeta{
		ID:            store.activeID,
		Path:          store.activePath,
		Kind:          kindRaw,
		Flags:         defaultFlags,
		CreatedAtNano: store.activeCreatedNano,
		MinSeq:        store.activeMinSeq,
		MaxSeq:        store.seq,
		RecordCount:   store.activeRecords,
		SizeBytes:     store.activeBytes,
	}
	store.manifest.Fragments = append(store.manifest.Fragments, meta)

	newID := store.manifest.NextFragmentID
	store.manifest.NextFragmentID = newID + 1
	now := time.Now().UnixNano()
	newHeader := FragmentHeader{
		Kind:        kindRaw,
		Flags:       defaultFlags,
		ID:          newID,
		CreatedNano: now,
		MinSeq:      store.seq + 1,
	}
	newFile, err := createFragmentFile(fragmentPath(store.dir, newID), newHeader)
	if err != nil {
		return err
	}
	store.activeFile = newFile
	store.activeID = newID
	store.activePath = fragmentFileName(newID)
	store.activeCreatedNano = now
	store.activeMinSeq = store.seq + 1
	store.activeRecords = 0
	store.activeBytes = fragmentHeaderSize
	store.manifest.ActiveID = newID
	store.manifest.ActivePath = store.activePath
	return writeManifestAtomic(store.dir, store.manifest)
}

func (store *Store) MergeGet(key string) (int64, bool) {
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.closed {
		return 0, false
	}
	value, ok := store.totals[key]
	return value, ok
}

func (store *Store) Get(key string) (int64, bool) {
	return store.MergeGet(key)
}

func (store *Store) MergeAll() map[string]int64 {
	store.mu.Lock()
	defer store.mu.Unlock()
	result := make(map[string]int64, len(store.totals))
	for key, value := range store.totals {
		result[key] = value
	}
	return result
}

func (store *Store) Stats() Stats {
	store.mu.Lock()
	defer store.mu.Unlock()
	return Stats{
		Compactions:      store.compactions,
		SealedFragments:  len(store.manifest.Fragments),
		ActiveRecords:    store.activeRecords,
		NextFragmentID:   store.manifest.NextFragmentID,
		CurrentSequence:  store.seq,
		MergeReadEnabled: store.mergeRead.Load(),
	}
}

func (store *Store) Close() error {
	store.mu.Lock()
	if store.closed {
		store.mu.Unlock()
		return nil
	}
	store.closed = true
	activeFile := store.activeFile
	if activeFile != nil {
		header := FragmentHeader{
			Kind:        kindRaw,
			Flags:       defaultFlags,
			ID:          store.activeID,
			CreatedNano: store.activeCreatedNano,
			MinSeq:      store.activeMinSeq,
			MaxSeq:      store.seq,
			RecordCount: uint64(store.activeRecords),
		}
		_ = rewriteFragmentHeader(activeFile, header)
		_ = activeFile.Sync()
		_ = activeFile.Close()
		store.activeFile = nil
	}
	store.mu.Unlock()

	store.compactWG.Wait()
	store.lock.release()
	return nil
}
