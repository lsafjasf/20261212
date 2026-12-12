package lsm

// Snapshot is a consistent point-in-time view at Seq. The fence freezes the
// active memtable (so all mem sources are immutable), references every frozen
// generation still queued for flush, and pins the SSTables visible at the
// fence so concurrent compaction cannot unlink their files.
type Snapshot struct {
	engine *Engine
	seq    uint64
	mems   []*memTable
	tables []*SSTable
	closed bool
}

func (s *Snapshot) Seq() uint64 { return s.seq }

func (s *Snapshot) sourceList() ([]entrySource, error) {
	sources := make([]entrySource, 0, len(s.mems)+len(s.tables))
	for _, mem := range s.mems {
		sources = append(sources, newMemSource(mem))
	}
	for _, table := range s.tables {
		source, err := table.source()
		if err != nil {
			return nil, err
		}
		sources = append(sources, source)
	}
	return sources, nil
}

// Iterate streams the resolved winners (including tombstones as alive=false).
func (s *Snapshot) Iterate() (*winnerIterator, error) {
	sources, err := s.sourceList()
	if err != nil {
		return nil, err
	}
	return newWinnerIterator(sources, s.seq)
}

// DumpLive returns the consistent live key/value map at the snapshot sequence.
func (s *Snapshot) DumpLive() (map[string][]byte, error) {
	iterator, err := s.Iterate()
	if err != nil {
		return nil, err
	}
	defer iterator.Close()
	out := make(map[string][]byte)
	for iterator.Next() {
		winner := iterator.Winner()
		if winner.alive {
			out[string(winner.key)] = winner.value
		}
	}
	if err := iterator.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// Get resolves one key inside the snapshot.
func (s *Snapshot) Get(key []byte) ([]byte, bool, error) {
	var best Entry
	found := false
	consider := func(entry Entry) {
		if entry.Seq > s.seq {
			return
		}
		if !found || entry.Seq > best.Seq {
			best = entry
			found = true
		}
	}
	for _, mem := range s.mems {
		if entry, ok := mem.latestAt(key, s.seq); ok {
			consider(entry)
		}
	}
	for _, table := range s.tables {
		if entry, ok := table.lookupAt(key, s.seq); ok {
			consider(entry)
		}
	}
	if !found || best.Kind == KindDelete {
		return nil, false, nil
	}
	return append([]byte(nil), best.Value...), true, nil
}

// Close releases pinned tables. If compaction already removed them from the
// active set and marked them deleted, the files are unlinked now.
func (s *Snapshot) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.engine.unpinTables(s.tables)
}
