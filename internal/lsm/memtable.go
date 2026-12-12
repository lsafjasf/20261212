package lsm

import "sort"

type memtable struct {
	entries map[string]Entry
	bytes   int
}

func newMemtable() *memtable {
	return &memtable{entries: make(map[string]Entry)}
}

func (m *memtable) put(entry Entry) {
	key := string(entry.Key)
	if old, ok := m.entries[key]; ok {
		m.bytes -= len(old.Key) + len(old.Value)
	}
	copied := cloneEntry(entry)
	m.entries[key] = copied
	m.bytes += len(copied.Key) + len(copied.Value)
}

func (m *memtable) get(key []byte) (Entry, bool) {
	entry, ok := m.entries[string(key)]
	return entry, ok
}

func (m *memtable) sorted() []Entry {
	out := make([]Entry, 0, len(m.entries))
	for _, entry := range m.entries {
		out = append(out, entry)
	}
	sort.Slice(out, func(i, j int) bool {
		return string(out[i].Key) < string(out[j].Key)
	})
	return out
}
