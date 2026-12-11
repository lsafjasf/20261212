package rangefilter

import (
	"sort"
	"sync"
)

type memTable struct {
	mu         sync.RWMutex
	entries    map[string]Entry
	maxEntries int
}

func newMemTable(maxEntries int) *memTable {
	if maxEntries <= 0 {
		maxEntries = 1 << 20
	}
	return &memTable{
		entries:    make(map[string]Entry, maxEntries),
		maxEntries: maxEntries,
	}
}

func (table *memTable) Put(entry Entry) {
	table.mu.Lock()
	table.entries[entry.Key] = entry
	table.mu.Unlock()
}

func (table *memTable) Delete(key string) {
	table.mu.Lock()
	table.entries[key] = Entry{Key: key, Deleted: true}
	table.mu.Unlock()
}

func (table *memTable) Get(key string) (Entry, bool) {
	table.mu.RLock()
	entry, ok := table.entries[key]
	table.mu.RUnlock()
	return entry, ok
}

func (table *memTable) Len() int {
	table.mu.RLock()
	defer table.mu.RUnlock()
	return len(table.entries)
}

func (table *memTable) Flush() []Entry {
	table.mu.Lock()
	entries := make([]Entry, 0, len(table.entries))
	for _, entry := range table.entries {
		entries = append(entries, entry)
	}
	clear(table.entries)
	table.mu.Unlock()

	sort.SliceStable(entries, func(i, j int) bool {
		return entries[i].Key < entries[j].Key
	})
	return entries
}
