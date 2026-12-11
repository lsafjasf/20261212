package snapstore

import (
	"sort"
	"time"
)

func (s *Store) ensureBlockLocked(payload []byte) (*blockMeta, error) {
	id := contentID(payload)
	if meta := s.blocks[id]; meta != nil {
		if _, err := readBlockFile(meta.path); err == nil {
			return meta, nil
		}
	}
	path, size, err := createBlockFile(s.root, id, payload)
	if err != nil {
		return nil, err
	}
	meta := &blockMeta{id: id, path: path, size: size}
	s.blocks[id] = meta
	return meta, nil
}

func (s *Store) Put(key string, payload []byte) error {
	return s.PutBatch(map[string][]byte{key: payload})
}

func (s *Store) PutBatch(entries map[string][]byte) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return ErrClosed
	}

	keys := make([]string, 0, len(entries))
	for key := range entries {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	newBlocks := make(map[string]*blockMeta, len(keys))
	record := catalogRecord{Type: "put", Entries: make([]catalogEntry, 0, len(keys))}
	for _, key := range keys {
		meta, err := s.ensureBlockLocked(entries[key])
		if err != nil {
			return err
		}
		newBlocks[key] = meta
		record.Entries = append(record.Entries, catalogEntry{
			Key: key, Block: meta.id, Size: meta.size,
		})
	}
	if err := s.log.append(record); err != nil {
		return err
	}
	for _, key := range keys {
		newMeta := newBlocks[key]
		if oldID, ok := s.active[key]; ok {
			oldMeta := s.blocks[oldID]
			if oldMeta != nil {
				oldMeta.refs--
				s.activeLen -= oldMeta.size
				if oldMeta.refs == 0 {
					s.gcNeeded.Store(true)
				}
			}
		}
		s.active[key] = newMeta.id
		newMeta.refs++
		s.activeLen += newMeta.size
	}
	return nil
}

func (s *Store) Delete(key string) error {
	return s.DeleteBatch([]string{key})
}

func (s *Store) DeleteBatch(keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return ErrClosed
	}
	unique := make(map[string]struct{}, len(keys))
	for _, key := range keys {
		unique[key] = struct{}{}
	}
	ordered := make([]string, 0, len(unique))
	for key := range unique {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	record := catalogRecord{Type: "del", Entries: make([]catalogEntry, 0, len(ordered))}
	for _, key := range ordered {
		if _, ok := s.active[key]; !ok {
			continue
		}
		record.Entries = append(record.Entries, catalogEntry{Key: key})
	}
	if len(record.Entries) == 0 {
		return nil
	}
	if err := s.log.append(record); err != nil {
		return err
	}
	for _, entry := range record.Entries {
		if blockID, ok := s.active[entry.Key]; ok {
			if meta := s.blocks[blockID]; meta != nil {
				meta.refs--
				s.activeLen -= meta.size
				if meta.refs == 0 {
					s.gcNeeded.Store(true)
				}
			}
			delete(s.active, entry.Key)
		}
	}
	return nil
}

func (s *Store) Get(key string) ([]byte, error) {
	s.mu.RLock()
	if s.closed.Load() {
		s.mu.RUnlock()
		return nil, ErrClosed
	}
	blockID, ok := s.active[key]
	meta := s.blocks[blockID]
	if !ok || meta == nil {
		s.mu.RUnlock()
		return nil, ErrKeyNotFound
	}
	meta.pins.Add(1)
	path := meta.path
	s.mu.RUnlock()
	defer meta.pins.Add(-1)
	return readBlockFile(path)
}

func (s *Store) CreateSnapshot(id string, ttl time.Duration) (*Snapshot, error) {
	return s.CreateSnapshotWithOverlay(id, ttl, nil)
}

// CreateSnapshotWithOverlay captures the active mapping plus immutable overlay
// blocks. Overlay keys are visible only through the snapshot, which is useful
// for versioned batches whose old blocks must later be reclaimed.
func (s *Store) CreateSnapshotWithOverlay(id string, ttl time.Duration, overlay map[string][]byte) (*Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return nil, ErrClosed
	}
	if _, ok := s.snapshots[id]; ok {
		return nil, ErrSnapshotExists
	}
	if _, ok := s.retired[id]; ok {
		return nil, ErrSnapshotExists
	}

	keys := make(map[string]string, len(s.active)+len(overlay))
	for key, blockID := range s.active {
		keys[key] = blockID
	}
	for key, payload := range overlay {
		meta, err := s.ensureBlockLocked(payload)
		if err != nil {
			return nil, err
		}
		keys[key] = meta.id
	}
	now := time.Now()
	snap := &Snapshot{
		id:        id,
		keys:      keys,
		blocks:    uniqueBlocks(keys),
		createdAt: now,
		store:     s,
	}
	if ttl > 0 {
		snap.expiresAt = now.Add(ttl)
	}
	record := catalogRecord{
		Type:      "snap",
		ID:        id,
		CreatedAt: snap.createdAt.UnixNano(),
		Keys:      cloneMap(keys),
	}
	if !snap.expiresAt.IsZero() {
		record.ExpiresAt = snap.expiresAt.UnixNano()
	}
	if err := s.log.append(record); err != nil {
		return nil, err
	}
	s.snapshots[id] = snap
	s.retainSnapshotBlocks(snap)
	return snap, nil
}

func (s *Store) Acquire(id string) (*Snapshot, error) {
	s.mu.RLock()
	if s.closed.Load() {
		s.mu.RUnlock()
		return nil, ErrClosed
	}
	snap := s.snapshots[id]
	if snap == nil {
		_, retired := s.retired[id]
		s.mu.RUnlock()
		if retired {
			return nil, ErrSnapshotRetired
		}
		return nil, ErrSnapshotNotFound
	}
	if !snap.expiresAt.IsZero() && !snap.expiresAt.After(time.Now()) {
		s.mu.RUnlock()
		_ = s.Retire(id, "expired")
		return nil, ErrSnapshotExpired
	}
	snap.pins.Add(1)
	s.mu.RUnlock()
	handle := &Snapshot{
		id:        snap.id,
		keys:      snap.keys,
		blocks:    snap.blocks,
		createdAt: snap.createdAt,
		expiresAt: snap.expiresAt,
		retiredAt: snap.retiredAt,
		reason:    snap.reason,
		store:     s,
		base:      snap,
		pinned:    true,
	}
	return handle, nil
}

func (s *Store) Retire(id, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return ErrClosed
	}
	return s.retireLocked(id, reason, time.Now())
}

func (s *Store) retireLocked(id, reason string, now time.Time) error {
	snap := s.snapshots[id]
	if snap == nil {
		if _, ok := s.retired[id]; ok {
			return nil
		}
		return ErrSnapshotNotFound
	}
	if reason == "" {
		reason = "manual"
	}
	if err := s.log.append(catalogRecord{
		Type: "retire", ID: id, Reason: reason, At: now.UnixNano(),
	}); err != nil {
		return err
	}
	delete(s.snapshots, id)
	snap.retiredAt = now
	snap.reason = reason
	s.retired[id] = snap
	s.gcNeeded.Store(true)
	s.cond.Broadcast()
	return nil
}

func (s *Store) retireExpired(now time.Time) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return 0, ErrClosed
	}
	before := len(s.snapshots)
	if err := s.retireExpiredLocked(now); err != nil {
		return 0, err
	}
	changed := before - len(s.snapshots)
	if changed > 0 {
		s.cond.Broadcast()
	}
	return changed, nil
}

func (s *Store) expiryLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case now := <-ticker.C:
			_, _ = s.retireExpired(now)
		}
	}
}

func (s *Store) reclaimerLoop() {
	defer s.wg.Done()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-ticker.C:
			if s.retiredCount() == 0 && !s.gcNeeded.Load() {
				continue
			}
			ctx, cancel := newCleanupContext(s.cfg.CleanupDeadline)
			_, _ = s.ReclaimAll(ctx, ReclaimOptions{IncludeOrphans: true})
			cancel()
		}
	}
}

func (s *Store) retiredCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.retired)
}

func (s *Store) observerClosed() {
	s.mu.Lock()
	s.cond.Broadcast()
	s.mu.Unlock()
}

func (s *Store) Close() error {
	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}
	s.stopOnce.Do(func() { close(s.stop) })
	s.mu.Lock()
	s.cond.Broadcast()
	s.mu.Unlock()
	s.wg.Wait()
	s.reclaimMu.Lock()
	defer s.reclaimMu.Unlock()
	return s.log.close()
}
