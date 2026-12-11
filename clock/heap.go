package clock

import (
	"container/heap"
	"time"
)

type job struct {
	id  uint64
	req Request
	due time.Time
}

type jobHeap struct {
	items []*job
	index map[uint64]int
}

func newJobHeap() *jobHeap {
	return &jobHeap{index: make(map[uint64]int)}
}

func (h *jobHeap) Len() int {
	return len(h.items)
}

func (h *jobHeap) Less(i, j int) bool {
	left, right := h.items[i], h.items[j]
	if left.due.Equal(right.due) {
		if left.req.Priority != right.req.Priority {
			return left.req.Priority == PriorityInteractive
		}
		return left.id < right.id
	}
	return left.due.Before(right.due)
}

func (h *jobHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.index[h.items[i].id] = i
	h.index[h.items[j].id] = j
}

func (h *jobHeap) Push(value any) {
	item := value.(*job)
	h.index[item.id] = len(h.items)
	h.items = append(h.items, item)
}

func (h *jobHeap) Pop() any {
	last := len(h.items) - 1
	item := h.items[last]
	h.items[last] = nil
	h.items = h.items[:last]
	delete(h.index, item.id)
	return item
}

func (h *jobHeap) add(item *job) {
	heap.Push(h, item)
}

func (h *jobHeap) remove(id uint64) (*job, bool) {
	index, ok := h.index[id]
	if !ok {
		return nil, false
	}
	return heap.Remove(h, index).(*job), true
}
