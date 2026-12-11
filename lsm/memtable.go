package lsm

import (
	"bytes"
	"sort"
	"sync"
)

// MemTable is a concurrency-safe latest-version map. Each key keeps the
// highest sequence number committed into this memtable.
type MemTable struct {
	id      uint64
	walPath string
	mu      sync.RWMutex
	entries map[string]Entry
	bytes   int64
}

func NewMemTable(id uint64, walPath string) *MemTable {
	return &MemTable{
		id:      id,
		walPath: walPath,
		entries: make(map[string]Entry),
	}
}

func (m *MemTable) ID() uint64      { return m.id }
func (m *MemTable) WALPath() string { return m.walPath }

func (m *MemTable) Put(e Entry) {
	key := string(e.Key)
	stored := e.clone()
	m.mu.Lock()
	if old, ok := m.entries[key]; ok {
		m.bytes -= int64(len(old.Key) + len(old.Value))
	}
	m.entries[key] = stored
	m.bytes += int64(len(stored.Key) + len(stored.Value))
	m.mu.Unlock()
}

func (m *MemTable) Get(key []byte) (Entry, bool) {
	m.mu.RLock()
	e, ok := m.entries[string(key)]
	m.mu.RUnlock()
	if !ok {
		return Entry{}, false
	}
	return e.clone(), true
}

func (m *MemTable) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.entries)
}

func (m *MemTable) Bytes() int64 {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.bytes
}

// SortedEntries returns stable clones ordered by user key.
func (m *MemTable) SortedEntries() []Entry {
	m.mu.RLock()
	out := make([]Entry, 0, len(m.entries))
	for _, e := range m.entries {
		out = append(out, e.clone())
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out
}
