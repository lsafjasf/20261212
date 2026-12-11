package scheduler

import "container/heap"

type readyItem struct {
	jobID    string
	priority Priority
	seq      uint64
	index    int
}

type readyQueue []*readyItem

func (q readyQueue) Len() int { return len(q) }

func (q readyQueue) Less(i, j int) bool {
	if q[i].priority != q[j].priority {
		return q[i].priority < q[j].priority
	}
	return q[i].seq < q[j].seq
}

func (q readyQueue) Swap(i, j int) {
	q[i], q[j] = q[j], q[i]
	q[i].index = i
	q[j].index = j
}

func (q *readyQueue) Push(value any) {
	item := value.(*readyItem)
	item.index = len(*q)
	*q = append(*q, item)
}

func (q *readyQueue) Pop() any {
	old := *q
	last := len(old) - 1
	item := old[last]
	old[last] = nil
	item.index = -1
	*q = old[:last]
	return item
}

func (q *readyQueue) push(item *readyItem) {
	heap.Push(q, item)
}

func (q *readyQueue) remove(item *readyItem) {
	if item == nil || item.index < 0 {
		return
	}
	heap.Remove(q, item.index)
}

func (q *readyQueue) update(item *readyItem, priority Priority) {
	if item == nil || item.index < 0 || item.priority == priority {
		return
	}
	item.priority = priority
	heap.Fix(q, item.index)
}

func (q *readyQueue) peek() *readyItem {
	if len(*q) == 0 {
		return nil
	}
	return (*q)[0]
}

type lockState struct {
	owner   string
	waiters []*lockWaiter
}

type lockWaiter struct {
	jobID    string
	priority Priority
	seq      uint64
}
