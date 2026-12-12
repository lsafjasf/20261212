package lsm

import "os"

// sstFilePattern is the on-disk name of a level table.
const sstFilePattern = "L%02d-%09d.sst"

// sstSet writes a sorted stream into one or more bounded SST files, rolling
// over at maxFileBytes. IDs come from the engine's monotonic allocator.
type sstSet struct {
	dir         string
	level       int
	blockTarget int
	maxBytes    int64
	nextID      func() uint64
	current     *sstWriter
	tables      []*SSTable
}

func newSSTSet(dir string, level int, blockTarget int, maxBytes int64, nextID func() uint64) (*sstSet, error) {
	if maxBytes <= 0 {
		maxBytes = 16 << 20
	}
	writer, err := newSSTWriter(dir, level, nextID(), blockTarget)
	if err != nil {
		return nil, err
	}
	return &sstSet{
		dir:         dir,
		level:       level,
		blockTarget: blockTarget,
		maxBytes:    maxBytes,
		nextID:      nextID,
		current:     writer,
	}, nil
}

func (s *sstSet) add(entry Entry) error {
	// Rough encoded size including the 17-byte record header plus the per-block
	// 8-byte trailer amortised at block granularity.
	estimated := int64(17+len(entry.Key)+len(entry.Value)) + 8
	if s.current.count > 0 && s.current.fileBytes+estimated >= s.maxBytes {
		table, err := s.current.finish(s.level, s.current.id)
		if err != nil {
			return err
		}
		if table != nil {
			s.tables = append(s.tables, table)
		}
		writer, err := newSSTWriter(s.dir, s.level, s.nextID(), s.blockTarget)
		if err != nil {
			return err
		}
		s.current = writer
	}
	return s.current.add(entry)
}

func (s *sstSet) finish() ([]*SSTable, error) {
	table, err := s.current.finish(s.level, s.current.id)
	if err != nil {
		return nil, err
	}
	if table != nil {
		s.tables = append(s.tables, table)
	}
	return s.tables, nil
}

func (s *sstSet) abort() {
	if s.current != nil {
		s.current.abort()
	}
	for _, table := range s.tables {
		_ = os.Remove(table.path)
	}
}
