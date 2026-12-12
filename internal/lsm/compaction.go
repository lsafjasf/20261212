package lsm

import (
	"bytes"
	"fmt"
	"os"
	"time"
)

func (e *Engine) compactLocked() (CompactionResult, error) {
	if e.fileCountLocked() <= 1 {
		return CompactionResult{}, nil
	}
	if e.prefixModeLocked() {
		return e.fullReclaimLocked(true)
	}
	return e.normalCompactLocked()
}

func (e *Engine) fullReclaimLocked(prefixAware bool) (CompactionResult, error) {
	start := time.Now()
	oldFiles := e.allFilesLocked()
	if len(oldFiles) == 0 {
		return CompactionResult{}, nil
	}
	entries, dropped := mergeLatest(oldFiles, true)
	inputs := int64(0)
	for _, table := range oldFiles {
		inputs += table.Size
	}
	newFiles, budget, err := e.writeMergedLocked(entries, 1, prefixAware)
	if err != nil {
		return CompactionResult{}, err
	}
	e.levels = [][]*sstable{{}, newFiles}
	for _, table := range oldFiles {
		_ = os.Remove(table.Path)
	}
	e.recordTempLocked(budget)
	e.observeFilesLocked()
	result := CompactionResult{
		InputFiles:    len(oldFiles),
		OutputFiles:   len(newFiles),
		InputBytes:    inputs,
		OutputBytes:   sumSizes(newFiles),
		Dropped:       dropped,
		Duration:      time.Since(start),
		TempPeak:      budget.peak,
		PrefixReclaim: prefixAware,
	}
	e.recordCompactionLocked(result)
	return result, nil
}

func (e *Engine) normalCompactLocked() (CompactionResult, error) {
	start := time.Now()
	source := -1
	if len(e.levels) > 0 && len(e.levels[0]) >= 2 {
		source = 0
	}
	if source < 0 {
		for level := len(e.levels) - 1; level >= 1; level-- {
			if len(e.levels[level]) > 2 {
				source = level
				break
			}
		}
	}
	if source < 0 {
		return CompactionResult{}, nil
	}
	target := source + 1
	e.ensureLevelLocked(target)
	inputs := append([]*sstable(nil), e.levels[source]...)
	inputs = append(inputs, e.levels[target]...)
	if len(inputs) == 0 {
		return CompactionResult{}, nil
	}
	dropTombstones := target == len(e.levels)-1
	entries, dropped := mergeLatest(inputs, dropTombstones)
	newFiles, budget, err := e.writeMergedLocked(entries, target, false)
	if err != nil {
		return CompactionResult{}, err
	}
	e.levels[source] = nil
	e.levels[target] = newFiles
	inputBytes := sumSizes(inputs)
	for _, table := range inputs {
		_ = os.Remove(table.Path)
	}
	e.recordTempLocked(budget)
	e.observeFilesLocked()
	result := CompactionResult{
		InputFiles:  len(inputs),
		OutputFiles: len(newFiles),
		InputBytes:  inputBytes,
		OutputBytes: sumSizes(newFiles),
		Dropped:     dropped,
		Duration:    time.Since(start),
		TempPeak:    budget.peak,
	}
	e.recordCompactionLocked(result)
	return result, nil
}

func (e *Engine) writeMergedLocked(entries []Entry, level int, prefixAware bool) ([]*sstable, *tempBudget, error) {
	basis := e.activeBytes
	if basis < 64<<10 {
		basis = 64 << 10
	}
	budget := newTempBudget(basis, e.opts.TempSpaceRatio)
	requestedTarget := e.opts.TargetFileBytes
	if prefixAware {
		desiredFiles := int64(e.opts.MaxFiles / 2)
		if desiredFiles < 4 {
			desiredFiles = 4
		}
		if adaptive := e.activeBytes / desiredFiles; adaptive > requestedTarget {
			requestedTarget = adaptive
		}
	}
	target, err := budget.target(requestedTarget)
	if err != nil {
		return nil, budget, err
	}
	writer := newSSTWriter(e.opts.Dir, level, e.nextSSTIDLocked, target, budget, prefixAware, e.opts.PrefixBytes)
	var files []*sstable
	for _, entry := range entries {
		if err := writer.add(entry); err != nil {
			writer.abort()
			for _, table := range files {
				_ = os.Remove(table.Path)
			}
			return nil, budget, err
		}
	}
	files, err = writer.finishAll()
	if err != nil {
		writer.abort()
		return nil, budget, err
	}
	if budget.peak > budget.limit {
		for _, table := range files {
			_ = os.Remove(table.Path)
		}
		return nil, budget, fmt.Errorf("%w: peak %d exceeds budget %d", ErrTempSpace, budget.peak, budget.limit)
	}
	return files, budget, nil
}

func mergeLatest(inputs []*sstable, dropTombstones bool) ([]Entry, int) {
	total := 0
	for _, table := range inputs {
		total += len(table.Entries)
	}
	all := make([]Entry, 0, total)
	for _, table := range inputs {
		all = append(all, table.Entries...)
	}
	sortEntries(all)
	out := make([]Entry, 0, len(all))
	dropped := 0
	var previous []byte
	for _, entry := range all {
		if previous != nil && bytes.Equal(previous, entry.Key) {
			dropped++
			continue
		}
		previous = entry.Key
		if entry.Kind == KindDelete && dropTombstones {
			dropped++
			continue
		}
		out = append(out, entry)
	}
	return out, dropped
}

func (e *Engine) recordCompactionLocked(result CompactionResult) {
	e.compactions++
	e.compactionInputBytes += uint64(result.InputBytes)
	e.compactionOutputBytes += uint64(result.OutputBytes)
	e.compactionDuration += result.Duration
}

func sumSizes(files []*sstable) int64 {
	var total int64
	for _, table := range files {
		total += table.Size
	}
	return total
}
