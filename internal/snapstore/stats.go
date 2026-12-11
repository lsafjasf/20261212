package snapstore

import (
	"sort"
	"time"
)

type SnapshotCounts struct {
	Active   int `json:"active"`
	Released int `json:"released"`
	Expired  int `json:"expired"`
}

type StoreStats struct {
	Root               string         `json:"root"`
	ActiveKeys         int            `json:"active_keys"`
	ActiveLogicalBytes int64          `json:"active_logical_bytes"`
	SnapshotCounts     SnapshotCounts `json:"snapshot_counts"`
	RetiredSnapshotIDs int            `json:"retired_snapshot_ids"`
	BlockFiles         int            `json:"block_files"`
	BlockBytes         int64          `json:"block_bytes"`
	ActiveObservers    map[string]int `json:"active_observers"`
}

func (s *Store) Stats() (StoreStats, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed.Load() {
		return StoreStats{}, ErrClosed
	}
	stats := StoreStats{
		Root:               s.root,
		ActiveKeys:         len(s.active),
		ActiveLogicalBytes: s.activeLen,
		RetiredSnapshotIDs: len(s.retired),
		ActiveObservers:    make(map[string]int),
	}
	stats.SnapshotCounts.Active = len(s.snapshots)
	stats.SnapshotCounts.Released = len(s.retired)
	for id, snap := range s.retired {
		if snap.reason == "expired" {
			stats.SnapshotCounts.Expired++
		}
		if pins := int(snap.pins.Load()); pins > 0 {
			stats.ActiveObservers[id] = pins
		}
	}
	for id, snap := range s.snapshots {
		if pins := int(snap.pins.Load()); pins > 0 {
			stats.ActiveObservers[id] = pins
		}
	}
	for range s.blocks {
		stats.BlockFiles++
	}
	for _, meta := range s.blocks {
		stats.BlockBytes += meta.size
	}
	return stats, nil
}

func (s *Store) RetiredSnapshotIDs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.retired))
	for id := range s.retired {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (s *Store) ActiveSnapshotIDs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.snapshots))
	for id := range s.snapshots {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
}

func (s *Store) HasSnapshot(id string) (active bool, retired bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, active = s.snapshots[id]
	_, retired = s.retired[id]
	return active, retired
}

func (s *Store) ExpiredSnapshotCount(now time.Time) int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	count := 0
	for _, snap := range s.snapshots {
		if !snap.expiresAt.IsZero() && !snap.expiresAt.After(now) {
			count++
		}
	}
	return count
}
