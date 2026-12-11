package snapstore

import (
	"sort"
	"time"
)

func (s *Snapshot) root() *Snapshot {
	if s.base != nil {
		return s.base
	}
	return s
}

func (s *Snapshot) ID() string { return s.id }

func (s *Snapshot) CreatedAt() time.Time { return s.root().createdAt }

func (s *Snapshot) ExpiresAt() time.Time { return s.root().expiresAt }

func (s *Snapshot) RetiredAt() time.Time { return s.root().retiredAt }

func (s *Snapshot) RetirementReason() string { return s.root().reason }

func (s *Snapshot) Observers() int { return int(s.root().pins.Load()) }

func (s *Snapshot) Keys() []string {
	keys := make([]string, 0, len(s.keys))
	for key := range s.keys {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (s *Snapshot) Get(key string) ([]byte, error) {
	if s.closed.Load() {
		return nil, ErrSnapshotClosed
	}
	blockID, ok := s.keys[key]
	if !ok {
		return nil, ErrKeyNotFound
	}
	s.store.mu.RLock()
	meta := s.store.blocks[blockID]
	if meta == nil {
		s.store.mu.RUnlock()
		return nil, ErrSnapshotClosed
	}
	meta.pins.Add(1)
	path := meta.path
	s.store.mu.RUnlock()
	defer meta.pins.Add(-1)
	return readBlockFile(path)
}

func (s *Snapshot) Scan(fn func(key string, value []byte) error) error {
	keys := s.Keys()
	for _, key := range keys {
		value, err := s.Get(key)
		if err != nil {
			return err
		}
		if err := fn(key, value); err != nil {
			return err
		}
	}
	return nil
}

func (s *Snapshot) Close() error {
	if s.closed.CompareAndSwap(false, true) {
		if s.pinned && s.base != nil {
			s.base.pins.Add(-1)
			s.store.observerClosed()
		}
	}
	return nil
}
