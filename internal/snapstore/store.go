package snapstore

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type blockMeta struct {
	id   string
	path string
	size int64
	refs int
	pins atomic.Int32
}

type Snapshot struct {
	id        string
	keys      map[string]string
	blocks    []string
	createdAt time.Time
	expiresAt time.Time
	retiredAt time.Time
	reason    string
	pins      atomic.Int32
	closed    atomic.Bool
	store     *Store
	base      *Snapshot
	pinned    bool
}

type Store struct {
	cfg  Config
	root string

	mu        sync.RWMutex
	cond      *sync.Cond
	active    map[string]string
	blocks    map[string]*blockMeta
	snapshots map[string]*Snapshot
	retired   map[string]*Snapshot
	activeLen int64

	log *catalogLog

	reclaimMu sync.Mutex
	closed    atomic.Bool
	gcNeeded  atomic.Bool
	stop      chan struct{}
	stopOnce  sync.Once
	wg        sync.WaitGroup
}

func Open(cfg Config) (*Store, error) {
	cfg = cfg.normalized()
	if cfg.Root == "" {
		return nil, fmt.Errorf("snapstore: root is required")
	}
	if err := os.MkdirAll(cfg.Root, 0o755); err != nil {
		return nil, err
	}
	if err := prepareDirectories(cfg.Root); err != nil {
		return nil, err
	}
	log, records, err := openCatalog(filepath.Join(cfg.Root, DefaultCatalogFile), cfg.SyncWrites)
	if err != nil {
		return nil, err
	}
	store := &Store{
		cfg:       cfg,
		root:      cfg.Root,
		active:    make(map[string]string),
		blocks:    make(map[string]*blockMeta),
		snapshots: make(map[string]*Snapshot),
		retired:   make(map[string]*Snapshot),
		log:       log,
		stop:      make(chan struct{}),
	}
	store.cond = sync.NewCond(&store.mu)
	if err := store.loadBlockDirectory(); err != nil {
		_ = log.close()
		return nil, err
	}
	if err := store.replay(records); err != nil {
		_ = log.close()
		return nil, err
	}
	if err := store.rebuildRefs(); err != nil {
		_ = log.close()
		return nil, err
	}
	if err := store.retireExpiredLocked(time.Now()); err != nil {
		_ = log.close()
		return nil, err
	}
	orphans, _ := store.releaseOrphans()
	for _, candidate := range orphans {
		removeBlockFile(candidate.path)
	}
	if !cfg.DisableAutoReclaim {
		store.startBackground()
	}
	return store, nil
}

func (s *Store) loadBlockDirectory() error {
	entries, err := os.ReadDir(filepath.Join(s.root, DefaultBlocksDirectory))
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		name := entry.Name()
		id := parseBlockID(name)
		if id == "" {
			continue
		}
		if _, exists := s.blocks[id]; exists {
			_ = os.Remove(filepath.Join(s.root, DefaultBlocksDirectory, name))
			continue
		}
		s.blocks[id] = &blockMeta{
			id:   id,
			path: filepath.Join(s.root, DefaultBlocksDirectory, name),
			size: info.Size(),
		}
	}
	return nil
}

func (s *Store) replay(records []catalogRecord) error {
	for _, record := range records {
		switch record.Type {
		case "put":
			for _, entry := range record.Entries {
				s.active[entry.Key] = entry.Block
			}
		case "del":
			for _, entry := range record.Entries {
				delete(s.active, entry.Key)
			}
		case "snap":
			snap := &Snapshot{
				id:        record.ID,
				keys:      cloneMap(record.Keys),
				blocks:    uniqueBlocks(record.Keys),
				createdAt: time.Unix(0, record.CreatedAt),
				expiresAt: unixTime(record.ExpiresAt),
				store:     s,
			}
			s.snapshots[snap.id] = snap
		case "retire":
			snap := s.snapshots[record.ID]
			if snap == nil {
				continue
			}
			snap.retiredAt = unixTime(record.At)
			snap.reason = record.Reason
			delete(s.snapshots, snap.id)
			s.retired[snap.id] = snap
		case "reclaimed":
			delete(s.retired, record.ID)
			delete(s.snapshots, record.ID)
		default:
			return fmt.Errorf("%w: unknown record type %q", ErrCorruptCatalog, record.Type)
		}
	}
	return nil
}

func (s *Store) rebuildRefs() error {
	for _, blockID := range s.active {
		meta := s.blocks[blockID]
		if meta == nil {
			return fmt.Errorf("snapstore: active block %s is missing", blockID)
		}
		meta.refs++
		s.activeLen += meta.size
	}
	for _, snap := range s.snapshots {
		for _, blockID := range snap.blocks {
			if s.blocks[blockID] == nil {
				return fmt.Errorf("snapstore: active snapshot %s block %s is missing", snap.id, blockID)
			}
		}
		s.retainSnapshotBlocks(snap)
	}
	for _, snap := range s.retired {
		s.retainSnapshotBlocks(snap)
	}
	return nil
}

func (s *Store) retainSnapshotBlocks(snap *Snapshot) {
	for _, blockID := range snap.blocks {
		if meta := s.blocks[blockID]; meta != nil {
			meta.refs++
		}
	}
}

func (s *Store) retireExpiredLocked(now time.Time) error {
	ids := make([]string, 0)
	for id, snap := range s.snapshots {
		if !snap.expiresAt.IsZero() && !snap.expiresAt.After(now) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		if err := s.retireLocked(id, "expired", now); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) startBackground() {
	s.wg.Add(2)
	go s.expiryLoop()
	go s.reclaimerLoop()
}

func cloneMap(input map[string]string) map[string]string {
	out := make(map[string]string, len(input))
	for key, value := range input {
		out[key] = value
	}
	return out
}

func uniqueBlocks(keys map[string]string) []string {
	seen := make(map[string]struct{}, len(keys))
	blocks := make([]string, 0, len(keys))
	for _, blockID := range keys {
		if _, ok := seen[blockID]; ok {
			continue
		}
		seen[blockID] = struct{}{}
		blocks = append(blocks, blockID)
	}
	sort.Strings(blocks)
	return blocks
}

func unixTime(nanos int64) time.Time {
	if nanos == 0 {
		return time.Time{}
	}
	return time.Unix(0, nanos)
}
