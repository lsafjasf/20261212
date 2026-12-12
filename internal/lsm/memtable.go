package lsm

import (
	"io"
)

// memTable is the in-memory generation of one memtable. The active table is
// mutated only while holding the engine commit lock. Once frozen it is never
// mutated again, which lets snapshot scans read it without the engine lock.
type memTable struct {
	versions map[string][]Entry
	// bytes counts the encoded key/value payload of every retained version.
	bytes int
}

func newMemTable() *memTable {
	return &memTable{versions: make(map[string][]Entry)}
}

func (m *memTable) add(entry Entry) {
	key := string(entry.Key)
	copied := cloneEntry(entry)
	m.versions[key] = append(m.versions[key], copied)
	m.bytes += len(copied.Key) + len(copied.Value)
}

func (m *memTable) sizeBytes() int { return m.bytes }

func (m *memTable) lenKeys() int { return len(m.versions) }

// latestAt returns the newest version of key with seq <= snapSeq. Versions are
// appended in monotonic seq order, so the walk is backwards.
func (m *memTable) latestAt(key []byte, snapSeq uint64) (Entry, bool) {
	versions := m.versions[string(key)]
	for i := len(versions) - 1; i >= 0; i-- {
		if versions[i].Seq <= snapSeq {
			return versions[i], true
		}
	}
	return Entry{}, false
}

// sortedEntries returns every retained version in (key asc, seq desc) order.
func (m *memTable) sortedEntries() []Entry {
	total := 0
	for _, versions := range m.versions {
		total += len(versions)
	}
	out := make([]Entry, 0, total)
	for _, versions := range m.versions {
		for _, entry := range versions {
			out = append(out, cloneEntry(entry))
		}
	}
	sortEntries(out)
	return out
}

// memSource adapts a materialised sorted memtable to the entrySource interface.
type memSource struct {
	entries []Entry
	pos     int
}

func newMemSource(m *memTable) *memSource {
	return &memSource{entries: m.sortedEntries()}
}

func (s *memSource) next() (Entry, error) {
	if s.pos >= len(s.entries) {
		return Entry{}, io.EOF
	}
	entry := s.entries[s.pos]
	s.pos++
	return entry, nil
}

func (s *memSource) close() error { return nil }
