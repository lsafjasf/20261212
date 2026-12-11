package snapstore

import (
	"sort"
	"time"
)

func (s *Store) releaseSnapshot(id string) ([]reclaimCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.retired[id]
	if snap == nil {
		return nil, nil
	}
	if snap.pins.Load() > 0 {
		return nil, nil
	}
	blockIDs := append([]string(nil), snap.blocks...)
	sort.Strings(blockIDs)
	candidates := make([]reclaimCandidate, 0, len(blockIDs))
	for _, blockID := range blockIDs {
		meta := s.blocks[blockID]
		if meta == nil {
			continue
		}
		if meta.refs > 0 {
			meta.refs--
		}
		if meta.refs != 0 || meta.pins.Load() != 0 {
			continue
		}
		delete(s.blocks, blockID)
		candidates = append(candidates, reclaimCandidate{path: meta.path, size: meta.size})
	}
	delete(s.retired, id)
	if err := s.log.appendNoSync(catalogRecord{
		Type: "reclaimed", ID: id, At: time.Now().UnixNano(),
	}); err != nil {
		return candidates, err
	}
	return candidates, nil
}

func (s *Store) releaseOrphans() ([]reclaimCandidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := make([]string, 0)
	for id, meta := range s.blocks {
		if meta.refs <= 0 && meta.pins.Load() == 0 {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	candidates := make([]reclaimCandidate, 0, len(ids))
	for _, id := range ids {
		meta := s.blocks[id]
		delete(s.blocks, id)
		candidates = append(candidates, reclaimCandidate{path: meta.path, size: meta.size})
	}
	return candidates, nil
}
