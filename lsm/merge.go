package lsm

import (
	"bytes"
	"container/heap"
)

// EntryIterator streams versioned entries in global merge order.
type EntryIterator interface {
	Next() (Entry, bool, error)
	Close() error
}

type sliceIterator struct {
	entries []Entry
	pos     int
}

func newSliceIterator(entries []Entry) *sliceIterator {
	return &sliceIterator{entries: entries}
}

func (it *sliceIterator) Next() (Entry, bool, error) {
	if it.pos >= len(it.entries) {
		return Entry{}, false, nil
	}
	e := it.entries[it.pos]
	it.pos++
	return e, true, nil
}

func (it *sliceIterator) Close() error { return nil }

type mergeItem struct {
	entry    Entry
	iterator EntryIterator
	index    int
}

type mergeHeap []*mergeItem

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(i, j int) bool {
	cmp := bytes.Compare(h[i].entry.Key, h[j].entry.Key)
	if cmp != 0 {
		return cmp < 0
	}
	return h[i].entry.Seq > h[j].entry.Seq
}
func (h mergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *mergeHeap) Push(x any)   { item := x.(*mergeItem); item.index = len(*h); *h = append(*h, item) }
func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.index = -1
	*h = old[:n-1]
	return item
}

// MergeIterator merges sorted iterators by key ascending and sequence descending.
type MergeIterator struct {
	heap mergeHeap
}

func NewMergeIterator(iterators ...EntryIterator) (*MergeIterator, error) {
	m := &MergeIterator{}
	for _, it := range iterators {
		e, ok, err := it.Next()
		if err != nil {
			_ = it.Close()
			return nil, err
		}
		if ok {
			heap.Push(&m.heap, &mergeItem{entry: e, iterator: it})
		} else {
			_ = it.Close()
		}
	}
	return m, nil
}

func (m *MergeIterator) Next() (Entry, bool, error) {
	if m.heap.Len() == 0 {
		return Entry{}, false, nil
	}
	item := heap.Pop(&m.heap).(*mergeItem)
	e := item.entry
	next, ok, err := item.iterator.Next()
	if err != nil {
		return Entry{}, false, err
	}
	if ok {
		heap.Push(&m.heap, &mergeItem{entry: next, iterator: item.iterator})
	} else {
		_ = item.iterator.Close()
	}
	return e, true, nil
}

func (m *MergeIterator) Close() error {
	var first error
	for _, item := range m.heap {
		if err := item.iterator.Close(); err != nil && first == nil {
			first = err
		}
	}
	m.heap = nil
	return first
}

// LatestIterator collapses adjacent versions of the same key and yields only
// the highest-sequence entry.
type LatestIterator struct {
	merge   *MergeIterator
	lastKey []byte
	hasLast bool
}

func NewLatestIterator(iterators ...EntryIterator) (*LatestIterator, error) {
	merge, err := NewMergeIterator(iterators...)
	if err != nil {
		return nil, err
	}
	return &LatestIterator{merge: merge}, nil
}

func (it *LatestIterator) Next() (Entry, bool, error) {
	for {
		e, ok, err := it.merge.Next()
		if err != nil || !ok {
			return Entry{}, ok, err
		}
		if it.hasLast && bytes.Equal(it.lastKey, e.Key) {
			continue
		}
		it.lastKey = append(it.lastKey[:0], e.Key...)
		it.hasLast = true
		return e, true, nil
	}
}

func (it *LatestIterator) Close() error { return it.merge.Close() }
