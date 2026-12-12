package counterstore

import (
	"os"
	"path/filepath"
	"sort"
	"time"
)

func (store *Store) maybeCompact() {
	store.mu.Lock()
	ready := len(store.manifest.Fragments) >= store.options.CompactThreshold
	store.mu.Unlock()
	if !ready || !store.compactRun.CompareAndSwap(false, true) {
		return
	}
	store.compactWG.Add(1)
	go func() {
		defer store.compactWG.Done()
		defer store.compactRun.Store(false)
		_ = store.Compact()
	}()
}

func (store *Store) WaitForCompactions() {
	store.compactWG.Wait()
}

// Compact merges every sealed fragment into one content-addressed-style compact
// fragment. The active fragment is never selected, so concurrent writes continue
// against the same file and sequence space.
func (store *Store) Compact() error {
	store.compactMutex.Lock()
	defer store.compactMutex.Unlock()

	store.mu.Lock()
	candidates := append([]FragmentMeta(nil), store.manifest.Fragments...)
	if len(candidates) == 0 {
		store.mu.Unlock()
		return nil
	}
	newID := store.manifest.NextFragmentID
	store.manifest.NextFragmentID = newID + 1
	compactSequence := store.seq
	store.mu.Unlock()

	merged := make(map[string]int64)
	for _, meta := range candidates {
		parsed, err := parseSegmentFile(filepath.Join(store.dir, meta.Path), false)
		if err != nil {
			return err
		}
		mergeTotals(merged, parsed.records)
	}

	keys := make([]string, 0, len(merged))
	for key := range merged {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	compactRecords := make([]Record, 0, len(keys))
	for _, key := range keys {
		compactRecords = append(compactRecords, Record{
			Seq:   compactSequence,
			Key:   key,
			Delta: merged[key],
		})
	}

	newPath := fragmentPath(store.dir, newID)
	header := FragmentHeader{
		Kind:        kindCompacted,
		Flags:       defaultFlags,
		ID:          newID,
		CreatedNano: time.Now().UnixNano(),
		MinSeq:      1,
		MaxSeq:      compactSequence,
		RecordCount: uint64(len(compactRecords)),
	}
	compactFile, err := createFragmentFile(newPath, header)
	if err != nil {
		return err
	}
	for _, record := range compactRecords {
		frame := encodeRecord(record)
		if _, err := compactFile.Write(frame); err != nil {
			_ = compactFile.Close()
			return err
		}
	}
	if err := compactFile.Sync(); err != nil {
		_ = compactFile.Close()
		return err
	}
	if err := compactFile.Close(); err != nil {
		return err
	}
	info, err := os.Stat(newPath)
	if err != nil {
		return err
	}

	candidateIDs := make(map[uint64]bool, len(candidates))
	for _, meta := range candidates {
		candidateIDs[meta.ID] = true
	}
	newMeta := FragmentMeta{
		ID:            newID,
		Path:          fragmentFileName(newID),
		Kind:          kindCompacted,
		Flags:         defaultFlags,
		CreatedAtNano: header.CreatedNano,
		MinSeq:        header.MinSeq,
		MaxSeq:        header.MaxSeq,
		RecordCount:   int64(len(compactRecords)),
		SizeBytes:     info.Size(),
	}

	store.mu.Lock()
	kept := make([]FragmentMeta, 0, len(store.manifest.Fragments))
	for _, meta := range store.manifest.Fragments {
		if !candidateIDs[meta.ID] {
			kept = append(kept, meta)
		}
	}
	kept = append(kept, newMeta)
	sort.Slice(kept, func(i, j int) bool { return kept[i].ID < kept[j].ID })
	store.manifest.Fragments = kept
	if store.manifest.NextFragmentID <= newID {
		store.manifest.NextFragmentID = newID + 1
	}
	if err := writeManifestAtomic(store.dir, store.manifest); err != nil {
		store.mu.Unlock()
		return err
	}
	store.compactions++
	store.mu.Unlock()

	for _, meta := range candidates {
		_ = os.Remove(filepath.Join(store.dir, meta.Path))
	}
	return nil
}

func (store *Store) RebuildFromFragments() (map[string]int64, error) {
	store.mu.Lock()
	manifest := *store.manifest
	activePath := store.manifest.ActivePath
	store.mu.Unlock()

	totals := make(map[string]int64)
	for _, meta := range manifest.Fragments {
		parsed, err := parseSegmentFile(filepath.Join(store.dir, meta.Path), false)
		if err != nil {
			return nil, err
		}
		mergeTotals(totals, parsed.records)
	}
	active, err := parseSegmentFile(filepath.Join(store.dir, activePath), true)
	if err != nil {
		return nil, err
	}
	mergeTotals(totals, active.records)
	return totals, nil
}

func (store *Store) removeOrphanFilesLocked() {
	entries, err := os.ReadDir(store.dir)
	if err != nil {
		return
	}
	referenced := make(map[string]bool)
	store.mu.Lock()
	referenced[store.manifest.ActivePath] = true
	for _, meta := range store.manifest.Fragments {
		referenced[meta.Path] = true
	}
	store.mu.Unlock()

	_ = os.Remove(manifestPath(store.dir) + ".tmp")
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			continue
		}
		if filepath.Ext(name) == ".tmp" {
			_ = os.Remove(filepath.Join(store.dir, name))
			continue
		}
		if len(name) == len(fragmentFileName(0)) && name[:9] == "fragment-" && filepath.Ext(name) == ".seg" {
			if !referenced[name] {
				_ = os.Remove(filepath.Join(store.dir, name))
			}
		}
	}
}
