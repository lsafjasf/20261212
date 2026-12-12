package lsm

import (
	"bytes"
	"sort"
	"sync"
)

type memTable struct {
	mu    sync.RWMutex
	data  map[string]record
	bytes int64
}

func newMemTable() *memTable {
	return &memTable{data: make(map[string]record)}
}

func (m *memTable) put(r record) int64 {
	key := string(r.Key)
	var delta int64
	m.mu.Lock()
	if old, ok := m.data[key]; ok {
		m.bytes -= old.logicalBytes()
		delta = -old.logicalBytes()
	}
	m.data[key] = r
	m.bytes += r.logicalBytes()
	delta += r.logicalBytes()
	m.mu.Unlock()
	return delta
}

func (m *memTable) get(key []byte) (record, bool) {
	m.mu.RLock()
	r, ok := m.data[string(key)]
	m.mu.RUnlock()
	return r, ok
}

func (m *memTable) size() int64 {
	m.mu.RLock()
	n := m.bytes
	m.mu.RUnlock()
	return n
}

func (m *memTable) len() int {
	m.mu.RLock()
	n := len(m.data)
	m.mu.RUnlock()
	return n
}

func (m *memTable) snapshot() []record {
	m.mu.RLock()
	records := make([]record, 0, len(m.data))
	for _, r := range m.data {
		records = append(records, r)
	}
	m.mu.RUnlock()
	sort.Slice(records, func(i, j int) bool {
		if c := bytes.Compare(records[i].Key, records[j].Key); c != 0 {
			return c < 0
		}
		return records[i].Seq < records[j].Seq
	})
	return records
}

func (m *memTable) clear() {
	m.mu.Lock()
	m.data = make(map[string]record)
	m.bytes = 0
	m.mu.Unlock()
}
