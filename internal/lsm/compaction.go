package lsm

import (
	"context"
	"os"
	"time"
)

// CompactionReport describes one completed compaction.
type CompactionReport struct {
	InputFiles      int
	OutputFiles     int
	InputBytes      int64
	OutputBytes     int64
	DroppedVersions int64
	Duration        time.Duration
}

// CompactOnce runs one policy-driven compaction: L0 into L1 when L0 holds at
// least two files, otherwise the widest deeper level merged with its next.
func (e *Engine) CompactOnce() (CompactionReport, error) {
	e.compactMu.Lock()
	defer e.compactMu.Unlock()

	e.mu.RLock()
	sourceLevel := -1
	if len(e.levels) > 0 && len(e.levels[0]) >= 2 {
		sourceLevel = 0
	} else {
		for level := len(e.levels) - 1; level >= 1; level-- {
			width := 4
			if len(e.levels[level]) >= width {
				sourceLevel = level
				break
			}
		}
	}
	var inputs []*SSTable
	targetLevel := 1
	if sourceLevel >= 0 {
		inputs = append(inputs, e.levels[sourceLevel]...)
		if sourceLevel+1 < len(e.levels) {
			inputs = append(inputs, e.levels[sourceLevel+1]...)
		}
		targetLevel = sourceLevel + 1
	}
	e.mu.RUnlock()

	if len(inputs) == 0 {
		return CompactionReport{}, nil
	}
	return e.runCompaction(inputs, targetLevel, sourceLevel, false)
}

// CompactAll flushes all memtables and merges every SST into a single L1
// generation, keeping only the newest version per key. It is the aggressive
// interleaving driver used by the acceptance benchmark and stress tests.
func (e *Engine) CompactAll() (CompactionReport, error) {
	e.compactMu.Lock()
	defer e.compactMu.Unlock()

	if err := e.Flush(); err != nil {
		return CompactionReport{}, err
	}

	e.mu.RLock()
	var inputs []*SSTable
	for _, level := range e.levels {
		inputs = append(inputs, level...)
	}
	e.mu.RUnlock()
	if len(inputs) == 0 {
		return CompactionReport{}, nil
	}
	return e.runCompaction(inputs, 1, -1, true)
}

// runCompaction merges inputs into targetLevel outputs and atomically installs
// them. When full is true the whole level hierarchy is replaced (except L0
// files that a concurrent flush installed after the input set was gathered).
// When sourceLevel >= 0 only that level and its target are replaced.
func (e *Engine) runCompaction(inputs []*SSTable, targetLevel, sourceLevel int, full bool) (CompactionReport, error) {
	start := time.Now()
	report := CompactionReport{InputFiles: len(inputs)}
	inputIDs := make(map[uint64]bool, len(inputs))
	for _, table := range inputs {
		inputIDs[table.id] = true
		report.InputBytes += table.size
	}

	sources := make([]entrySource, 0, len(inputs))
	for _, table := range inputs {
		source, err := table.source()
		if err != nil {
			return CompactionReport{}, err
		}
		sources = append(sources, source)
	}
	merge, err := newMergeIterator(sources)
	if err != nil {
		return CompactionReport{}, err
	}

	set, err := newSSTSet(e.opts.Dir, targetLevel, e.opts.BlockBytes, e.opts.TargetFileBytes, e.allocIDForFlush)
	if err != nil {
		_ = merge.Close()
		return CompactionReport{}, err
	}

	// The merge order is (key asc, seq desc); emitting the first record per key
	// keeps exactly the newest version. Tombstones are retained so a deleted
	// key can never resurrect through later compactions.
	var lastKey string
	for merge.Next() {
		entry := merge.Entry()
		key := string(entry.Key)
		if key == lastKey {
			report.DroppedVersions++
			continue
		}
		lastKey = key
		if err := set.add(entry); err != nil {
			set.abort()
			_ = merge.Close()
			return CompactionReport{}, err
		}
	}
	if err := merge.Err(); err != nil {
		set.abort()
		_ = merge.Close()
		return CompactionReport{}, err
	}
	_ = merge.Close()

	outputs, err := set.finish()
	if err != nil {
		return CompactionReport{}, err
	}
	report.OutputFiles = len(outputs)
	for _, table := range outputs {
		report.OutputBytes += table.size
	}

	// Install under the commit lock and retire the inputs.
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		for _, table := range outputs {
			_ = os.Remove(table.path)
		}
		return CompactionReport{}, ErrClosed
	}
	var unlink []string
	if full {
		preservedL0 := make([]*SSTable, 0)
		if len(e.levels) > 0 {
			for _, table := range e.levels[0] {
				if !inputIDs[table.id] {
					preservedL0 = append(preservedL0, table)
				}
			}
		}
		e.levels = [][]*SSTable{preservedL0, outputs}
	} else {
		e.ensureLevelLocked(targetLevel)
		if sourceLevel == 0 {
			preserved := make([]*SSTable, 0)
			for _, table := range e.levels[0] {
				if !inputIDs[table.id] {
					preserved = append(preserved, table)
				}
			}
			e.levels[0] = preserved
		} else {
			e.levels[sourceLevel] = nil
		}
		e.levels[targetLevel] = outputs
	}
	for _, table := range inputs {
		table.removed = true
		if table.refs == 0 {
			unlink = append(unlink, table.path)
		}
	}
	e.compactions++
	e.compactionInputBytes += uint64(report.InputBytes)
	e.compactionOutputBytes += uint64(report.OutputBytes)
	report.Duration = time.Since(start)
	e.compactionDuration += report.Duration
	e.mu.Unlock()

	for _, path := range unlink {
		_ = os.Remove(path)
	}
	return report, nil
}

func (e *Engine) backgroundCompaction(ctx context.Context) {
	defer e.bgWG.Done()
	interval := e.opts.CompactionInterval
	if interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := e.CompactOnce(); err != nil && err != ErrClosed {
				e.mu.Lock()
				e.bgErrors++
				e.lastBGError = "compaction: " + err.Error()
				e.mu.Unlock()
				e.logf("background compaction: %v", err)
			}
		}
	}
}
