package lsm

import (
	"container/heap"
	"io"
)

// entrySource is a forward stream of entries in (key asc, seq desc) order.
type entrySource interface {
	next() (Entry, error)
	close() error
}

type mergeItem struct {
	entry Entry
	src   int
}

type mergeHeap []mergeItem

func (h mergeHeap) Len() int           { return len(h) }
func (h mergeHeap) Less(i, j int) bool { return entryLess(h[i].entry, h[j].entry) }
func (h mergeHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)        { *h = append(*h, x.(mergeItem)) }
func (h *mergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// mergeIterator merges any number of sorted sources into one global
// (key asc, seq desc) stream using a bounded heap.
type mergeIterator struct {
	sources []entrySource
	heap    mergeHeap
	current Entry
	err     error
}

func newMergeIterator(sources []entrySource) (*mergeIterator, error) {
	it := &mergeIterator{sources: sources}
	for i, source := range sources {
		entry, err := source.next()
		if err == io.EOF {
			continue
		}
		if err != nil {
			_ = it.Close()
			return nil, err
		}
		heap.Push(&it.heap, mergeItem{entry: entry, src: i})
	}
	return it, nil
}

func (it *mergeIterator) Next() bool {
	if it.err != nil || it.heap.Len() == 0 {
		return false
	}
	item := heap.Pop(&it.heap).(mergeItem)
	it.current = item.entry
	entry, err := it.sources[item.src].next()
	switch {
	case err == nil:
		heap.Push(&it.heap, mergeItem{entry: entry, src: item.src})
	case err == io.EOF:
		// source exhausted
	default:
		it.err = err
	}
	return true
}

func (it *mergeIterator) Entry() Entry { return it.current }
func (it *mergeIterator) Err() error   { return it.err }

func (it *mergeIterator) Close() error {
	if it == nil {
		return nil
	}
	var firstErr error
	for _, source := range it.sources {
		if err := source.close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// winner is one resolved key at a snapshot sequence.
type winner struct {
	key   []byte
	value []byte
	seq   uint64
	alive bool // false means the winning version is a tombstone
}

// winnerIterator collapses the global version stream to at most one winner per
// key at snapSeq. Because each key's versions arrive seq-desc, the first
// record with seq <= snapSeq is the consistent visible version.
type winnerIterator struct {
	merge   *mergeIterator
	snapSeq uint64
	current winner
	curKey  string
	decided bool
	err     error
}

func newWinnerIterator(sources []entrySource, snapSeq uint64) (*winnerIterator, error) {
	merge, err := newMergeIterator(sources)
	if err != nil {
		return nil, err
	}
	return &winnerIterator{merge: merge, snapSeq: snapSeq}, nil
}

func (it *winnerIterator) Next() bool {
	for it.merge.Next() {
		entry := it.merge.Entry()
		key := string(entry.Key)
		if key != it.curKey {
			it.curKey = key
			it.decided = false
		}
		if it.decided || entry.Seq > it.snapSeq {
			continue
		}
		it.decided = true
		it.current = winner{
			key:   entry.Key,
			seq:   entry.Seq,
			alive: entry.Kind == KindPut,
		}
		if entry.Kind == KindPut {
			it.current.value = entry.Value
		}
		return true
	}
	if err := it.merge.Err(); err != nil {
		it.err = err
	}
	return false
}

func (it *winnerIterator) Winner() winner { return it.current }
func (it *winnerIterator) Err() error     { return it.err }
func (it *winnerIterator) Close() error {
	if it == nil || it.merge == nil {
		return nil
	}
	return it.merge.Close()
}
